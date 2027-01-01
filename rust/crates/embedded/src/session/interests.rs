//! One wake and one immutable snapshot for all selections under this handle's authority.
use std::{collections::{BTreeMap, VecDeque}, sync::Arc};

use async_trait::async_trait;
use rtdb_client_api::{
    Anomaly, ChangePage, CursorEnd, Cut, Feed, Follow, InterestEvent, InterestPage, InterestSource, InterestStream, Notice, Version,
    changes::ChangeGroup, interest::Selection,
};
use rtdb_changes::changes::delivery;
use tokio::sync::watch;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod interest_step;
use interest_step::{Contribution, Next};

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

/// A page under construction belongs to one snapshot and is discarded on any early return.
struct SharedPage {
    through: Cut,
    commits: BTreeMap<Version, Vec<InterestEvent>>,
}

impl SharedPage {
    fn accept(&mut self, id: u64, contribution: Contribution<Feed, Anomaly>) -> std::ops::ControlFlow<Option<Notice>> {
        use std::ops::ControlFlow::{Break, Continue};
        match contribution {
            Contribution::Ready(feed) => match self.include(id, feed) {
                Some(end) => Break(Some(Notice::Ended(end))),
                None => Continue(()),
            },
            Contribution::Wait => Break(None),
            Contribution::Drop { id, anomaly } => Break(Some(Notice::Dropped { id, anomaly })),
        }
    }

    fn include(&mut self, id: u64, feed: Feed) -> Option<CursorEnd> {
        match feed {
            Feed::Page(page) => { self.merge(id, page); None }
            Feed::Restored(marker) => Some(CursorEnd::Restored(marker)),
            Feed::Expired(rebuild) => Some(CursorEnd::Expired(rebuild)),
        }
    }

    fn merge(&mut self, id: u64, page: ChangePage) {
        if delivery::shortens(Some(self.through.basis.version().0), page.through.basis.version().0) {
            self.through = page.through;
        }
        for group in page.commits {
            if !interest_step::includes(group.at.0, self.through.basis.version().0) { break; }
            self.commits.entry(group.at).or_default().extend(
                group.events.into_iter().map(|event| InterestEvent { interest: id, event }),
            );
        }
    }

    fn finish(self) -> InterestPage {
        // A later selection can shorten the prefix of a page already gathered.
        let end = self.through.basis.version().0;
        let commits = self.commits.into_iter().take_while(|(at, _)| interest_step::includes(at.0, end))
            .map(|(at, events)| ChangeGroup { at, events }).collect();
        InterestPage { through: self.through, commits }
    }
}

impl LocalFeed {
    async fn wait_notice(&mut self, read: bool) -> Notice {
        loop {
            self.turned.mark_unchanged();
            if read && let Some(notice) = self.poll_page() { return notice; }
            if self.turned.changed().await.is_err() { return Notice::Failed(unavailable("The database was closed")); }
        }
    }

    fn poll_page(&mut self) -> Option<Notice> {
        match self.page() {
            Ok(notice) => notice,
            Err(error) => Some(Notice::Broken(error)),
        }
    }

    fn page(&mut self) -> Result<Option<Notice>, Anomaly> {
        let snapshot = self.database.held(Standalone::snapshot).map_err(storage)?;
        let mut shared = SharedPage { through: snapshot.cut().into(), commits: BTreeMap::new() };
        for (&id, selection) in &self.selections {
            let follow = Follow { selection: selection.clone(), after: self.after, limit_commits: 0 };
            let read = first_page(&snapshot, &follow, self.database.scope());
            let contribution = interest_step::contribution(id, read);
            if let std::ops::ControlFlow::Break(notice) = shared.accept(id, contribution) {
                if let Some(Notice::Dropped { id, .. }) = &notice { self.selections.remove(id); }
                return Ok(notice);
            }
        }
        let page = shared.finish();
        self.after = page.through.basis.version();
        Ok(Some(Notice::Page(page)))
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
        let read = match interest_step::next_notice(self.replies.pop_front(), self.selections.len()) {
            Next::Reply(reply) => return reply,
            Next::Read => true,
            Next::Wait => false,
        };
        self.wait_notice(read).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_client_api::ChangeEvent;
    use rtdb_storage_encoding::coord;
    use rtdb_schema::model::TableName;
    use rtdb_value::timestamp::Timestamp;

    #[test]
    fn a_quiet_selection_caps_earlier_and_later_events_inclusively() {
        let cut = |version| Cut { basis: coord::Cut::new([1; 16], version), timestamp: Timestamp(version as i64) };
        let event = ChangeEvent::Unnamed { table: TableName::new("app", "notes").unwrap() };
        let group = |at| ChangeGroup { at: Version(at), events: vec![event.clone()] };
        let long = ChangePage { after: Version(1), through: cut(3), commits: vec![group(2), group(3)] };
        let quiet = ChangePage { after: Version(1), through: cut(2), commits: vec![] };
        for selections in [[(7, long.clone()), (8, quiet.clone())], [(8, quiet), (7, long)]] {
            let mut shared = SharedPage { through: cut(4), commits: BTreeMap::new() };
            for (id, page) in selections { shared.merge(id, page); }
            let page = shared.finish();
            assert_eq!(page.through, cut(2));
            assert_eq!(page.commits, [ChangeGroup {
                at: Version(2), events: vec![InterestEvent { interest: 7, event: event.clone() }],
            }]);
        }
    }

    #[test]
    fn only_a_failed_selection_is_dropped() {
        let failed: Result<Option<u8>, u8> = Err(17);
        assert!(matches!(interest_step::contribution(42, failed), Contribution::Drop { id: 42, anomaly: 17 }));
        assert!(matches!(interest_step::contribution::<u8, u8>(42, Ok(None)), Contribution::Wait));
    }
}
