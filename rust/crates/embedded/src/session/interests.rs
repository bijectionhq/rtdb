//! One wake and one immutable snapshot for all selections under this handle's authority.
use std::{collections::{BTreeMap, VecDeque}, sync::Arc};

use async_trait::async_trait;
use rtdb_client_api::{
    Anomaly, CursorEnd, Feed, Follow, InterestEvent, InterestPage, InterestSource, InterestStream, Notice, Version,
    changes::ChangeGroup, interest::Selection,
};
use tokio::sync::watch;

use super::{EmbeddedDatabase, first_page, storage, unavailable};
use crate::Standalone;

impl InterestSource for EmbeddedDatabase {
    fn open(self: Arc<Self>, after: Version) -> Box<dyn InterestStream> {
        Box::new(LocalFeed {
            turned: self.shared.core.turned.subscribe(), database: self, after,
            selections: BTreeMap::new(), replies: VecDeque::new(),
        })
    }

    fn learn(&self, _: &Anomaly) {} // The directory has no route.
}

struct LocalFeed {
    database: Arc<EmbeddedDatabase>,
    turned: watch::Receiver<()>,
    after: Version,
    selections: BTreeMap<u64, Selection>,
    replies: VecDeque<Notice>,
}

impl LocalFeed {
    fn page(&mut self) -> Result<Option<Notice>, Anomaly> {
        if self.selections.is_empty() { return Ok(None); }
        let snapshot = self.database.held(Standalone::snapshot).map_err(storage)?;
        let mut through = rtdb_client_api::Cut::from(snapshot.cut());
        let mut commits = BTreeMap::<Version, Vec<InterestEvent>>::new();
        for (&id, selection) in &self.selections {
            let follow = Follow { selection: selection.clone(), after: self.after, limit_commits: 0 };
            let page = match first_page(&snapshot, &follow, self.database.scope()) {
                Ok(Some(Feed::Page(page))) => page,
                Ok(Some(Feed::Restored(marker))) => return Ok(Some(Notice::Ended(CursorEnd::Restored(marker)))),
                Ok(Some(Feed::Expired(rebuild))) => return Ok(Some(Notice::Ended(CursorEnd::Expired(rebuild)))),
                Ok(None) => return Ok(None),
                Err(anomaly) => {
                    self.selections.remove(&id);
                    return Ok(Some(Notice::Dropped { id, anomaly }));
                }
            };
            // A dense selection can hit its byte limit before any other selection.
            if page.through.basis.version() < through.basis.version() {
                through = page.through;
            }
            for group in page.commits {
                if group.at > through.basis.version() { break; }
                commits.entry(group.at).or_default().extend(group.events.into_iter().map(|event| InterestEvent { interest: id, event }));
            }
        }
        self.after = through.basis.version();
        let commits = commits.into_iter().take_while(|(at, _)| *at <= self.after)
            .map(|(at, events)| ChangeGroup { at, events }).collect();
        Ok(Some(Notice::Page(InterestPage { through, commits })))
    }
}

#[async_trait]
impl InterestStream for LocalFeed {
    fn register(&mut self, id: u64, selection: &Selection) {
        self.selections.insert(id, selection.clone());
        self.replies.push_back(Notice::Registered { id, after: self.after });
    }

    fn unregister(&mut self, id: u64) {
        self.selections.remove(&id);
        self.replies.push_back(Notice::Unregistered { id });
    }

    async fn next(&mut self) -> Notice {
        if let Some(reply) = self.replies.pop_front() { return reply; }
        loop {
            self.turned.mark_unchanged();
            match self.page() {
                Ok(Some(notice)) => return notice,
                Err(error) => return Notice::Broken(error),
                Ok(None) => {}
            }
            if self.turned.changed().await.is_err() { return Notice::Failed(unavailable("The database was closed")); }
        }
    }
}
