//! One change feed that carries many interests under one authority.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod shared_step;

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc, time::Duration};

use async_trait::async_trait;
use bijection_effects::{Monotonic, Tick};
use futures::{FutureExt, StreamExt, channel::mpsc, future::BoxFuture};
use rtdb_adapter_api::v1::{changes_frame::Outcome, tables as proto};
use rtdb_client_api::{COMMANDS_IN_FLIGHT, CursorEnd, Feed, InterestEvent, InterestPage, InterestStream, Notice};
use rtdb_changes::{changes::ChangeGroup, interest::{ChangeProjection, Selection}};
use rtdb_storage_encoding::coord::{DatabaseId, Version};
use rtdb_value::error::Anomaly;
use tonic::Streaming;

use super::{Commands, Heard, Read, end, ended, event, gap, lost, read_page, registration};
use shared_step::{Ends, Joined};
use crate::{answers::{self, malformed}, retry::may_repeat};

type Opened = Result<Streaming<rtdb_adapter_api::v1::ChangesFrame>, Anomaly>;

/// A feed that is on its way, or open.
enum Replies {
    Opening(BoxFuture<'static, Opened>),
    Open(Streaming<rtdb_adapter_api::v1::ChangesFrame>),
}

impl Replies {
    /// The opening is kept between two waits, so a wait that is given up does not begin it anew.
    async fn next(&mut self) -> Result<Option<rtdb_adapter_api::v1::ChangesFrame>, Anomaly> {
        loop {
            match self {
                Self::Opening(opening) => {
                    let replies = opening.await?;
                    *self = Self::Open(replies);
                }
                Self::Open(replies) => return replies.message().await.map_err(answers::failed),
            }
        }
    }
}

pub(crate) struct SharedFeed {
    clock: Arc<dyn Monotonic>,
    patience: Duration,
    /// It has room for every command that the peer has not answered.
    commands: mpsc::Sender<rtdb_adapter_api::v1::ChangesRequest>,
    replies: Replies,
    /// When the next answer is due. None while nothing was asked.
    due: Option<Tick>,
    cursor: SharedCursor,
}

/// Where the feed stands, and what it follows.
struct SharedCursor {
    id: DatabaseId,
    after: Version,
    /// The projection of each interest, until the server has acknowledged its end: a page on its way still names it.
    followed: BTreeMap<u64, ChangeProjection>,
    /// The interests whose registration has no answer yet.
    asked: BTreeSet<u64>,
}

impl SharedFeed {
    /// `open` sends the commands that it is given after those that begin the feed.
    pub(crate) fn new(
        id: DatabaseId, after: Version, clock: Arc<dyn Monotonic>, patience: Duration, open: impl FnOnce(Commands) -> BoxFuture<'static, Opened>,
    ) -> Self {
        let (commands, rest) = mpsc::channel(COMMANDS_IN_FLIGHT);
        let due = Some(clock.now() + patience);
        // The feed lives for as long as its commands do not end, which is as long as their sender.
        let replies = Replies::Opening(open(rest.boxed()).fuse().boxed());
        Self { clock, patience, commands, replies, due, cursor: SharedCursor { id, after, followed: BTreeMap::new(), asked: BTreeSet::new() } }
    }

    /// A feed that has ended takes no command, and says so in its next notice. One that is sent more than it has room for ends.
    fn send(&mut self, command: rtdb_adapter_api::v1::ChangesRequest) {
        if self.commands.try_send(command).is_err_and(|refused| refused.is_full()) { self.commands.close_channel(); }
    }

    async fn hear(&mut self) -> Option<Notice> {
        let Self { clock, replies, due, .. } = self;
        let reply = tokio::select! {
            biased;
            reply = replies.next() => reply,
            () = overdue(&**clock, *due) => Err(answers::unanswered()),
        };
        self.heard(reply)
    }

    /// The next answer is due from here on.
    fn heard(&mut self, reply: Result<Option<rtdb_adapter_api::v1::ChangesFrame>, Anomaly>) -> Option<Notice> {
        let notice = match reply {
            Ok(Some(reply)) => self.cursor.hear(reply),
            Ok(None) => Some(Notice::Broken(ended())),
            Err(anomaly) => {
                let goes_on = may_repeat(&anomaly);
                told(lost(anomaly, goes_on))
            }
        };
        self.due = shared_step::is_awaiting(self.cursor.asked.len()).then(|| self.clock.now() + self.patience);
        notice
    }
}

#[async_trait]
impl InterestStream for SharedFeed {
    fn register(&mut self, id: u64, selection: &Selection) {
        self.cursor.followed.insert(id, selection.projection.clone());
        self.cursor.asked.insert(id);
        self.due.get_or_insert(self.clock.now() + self.patience);
        self.send(registration(id, selection));
    }

    fn unregister(&mut self, id: u64) {
        self.send(rtdb_adapter_api::v1::ChangesRequest { command: Some(rtdb_adapter_api::v1::changes_request::Command::Unregister(id)) });
    }

    async fn next(&mut self) -> Notice {
        loop {
            if let Some(notice) = self.hear().await { return notice; }
        }
    }
}

/// Waits until an answer is overdue. None is while nothing was asked.
async fn overdue(clock: &dyn Monotonic, due: Option<Tick>) {
    match due {
        Some(due) => clock.sleep_until(due).await,
        None => std::future::pending().await,
    }
}

/// What an end of the feed is to the interests on it.
fn told(heard: Heard) -> Option<Notice> {
    match heard {
        Heard::Nothing | Heard::Registered => None,
        Heard::Told(feed) => Some(cursor_ended(feed)),
        Heard::Broken(anomaly) => Some(Notice::Broken(anomaly)),
        Heard::Failed(anomaly) => Some(Notice::Failed(anomaly)),
    }
}

/// A refusal of the feed tells why its cursor goes no further, and never a page.
fn cursor_ended(feed: Feed) -> Notice {
    match feed {
        Feed::Restored(restore) => Notice::Ended(CursorEnd::Restored(restore)),
        Feed::Expired(rebuild) => Notice::Ended(CursorEnd::Expired(rebuild)),
        Feed::Page(_) => Notice::Failed(malformed()),
    }
}

impl SharedCursor {
    fn hear(&mut self, reply: rtdb_adapter_api::v1::ChangesFrame) -> Option<Notice> {
        self.read(reply).unwrap_or_else(|anomaly| Some(Notice::Failed(anomaly)))
    }

    fn read(&mut self, reply: rtdb_adapter_api::v1::ChangesFrame) -> Result<Option<Notice>, Anomaly> {
        answers::from_database(self.id, &reply.database_id)?;
        Ok(match reply.outcome.ok_or_else(malformed)? {
            Outcome::Registered(registered) => Some(self.registered(&registered)?),
            Outcome::InterestRefused(refused) => Some(self.refused(refused)?),
            Outcome::Unregistered(id) => Some(self.unregistered(id)),
            Outcome::Page(page) => self.page(&page)?,
            ending => self.ending(ending)?,
        })
    }

    /// What an outcome ends. [`Self::read`] takes every answer to a command and every page.
    fn ending(&mut self, outcome: Outcome) -> Result<Option<Notice>, Anomaly> {
        Ok(match outcome {
            Outcome::Restored(restored) => Some(Notice::Ended(CursorEnd::Restored(answers::restore(&restored)?))),
            Outcome::Ended(over) => Some(self.interest_ended(over)?),
            Outcome::Refusal(refusal) => told(end(self.id, Some(refusal))),
            authority => self.authority(authority)?,
        })
    }

    fn unregistered(&mut self, id: u64) -> Notice {
        self.followed.remove(&id);
        Notice::Unregistered { id }
    }

    fn registered(&mut self, registered: &proto::InterestRegistered) -> Result<Notice, Anomaly> {
        let id = registered.id;
        match shared_step::joined(self.asked.remove(&id), registered.after, self.after.0) {
            Joined::Unasked => Err(malformed()),
            Joined::Elsewhere => Ok(Notice::Broken(gap())),
            Joined::Here => Ok(Notice::Registered { id, after: self.after }),
        }
    }

    fn refused(&mut self, refused: proto::InterestRefused) -> Result<Notice, Anomaly> {
        let proto::InterestRefused { id, refusal } = refused;
        if !self.asked.remove(&id) { return Err(malformed()); }
        self.followed.remove(&id);
        let anomaly = answers::rejection(&refusal.ok_or_else(malformed)?);
        if may_repeat(&anomaly) { return Ok(Notice::Broken(anomaly)); }
        Ok(Notice::Refused { id, anomaly })
    }

    fn interest_ended(&mut self, over: proto::InterestEnded) -> Result<Notice, Anomaly> {
        let proto::InterestEnded { id, refusal } = over;
        let refusal = refusal.ok_or_else(malformed)?;
        let lapsed = matches!(refusal.reason(), Some(proto::Reason::Unauthorized(_)));
        match shared_step::ended(lapsed, self.followed.contains_key(&id)) {
            Ends::Feed => Ok(Notice::Broken(ended())),
            Ends::Unknown => Err(malformed()),
            Ends::Interest => Ok(self.dropped(id, &refusal)),
        }
    }

    /// Takes one interest off the feed. Another feed can carry it again where the refusal passes.
    fn dropped(&mut self, id: u64, refusal: &proto::Refusal) -> Notice {
        self.followed.remove(&id);
        let anomaly = answers::rejection(refusal);
        if may_repeat(&anomaly) { Notice::Broken(anomaly) } else { Notice::Dropped { id, anomaly } }
    }

    /// What an outcome says of the authority of the feed. [`Self::read`] and [`Self::ending`] take every other outcome.
    fn authority(&self, outcome: Outcome) -> Result<Option<Notice>, Anomaly> {
        Ok(match outcome {
            Outcome::AuthorityRefused(proto::AuthorityRefused { refusal, .. }) => told(end(self.id, refusal)),
            // The one authority of the feed lapsed. The next feed has a fresh one, and says so if that is refused too.
            Outcome::AuthorityEnded(_) => Some(Notice::Broken(ended())),
            Outcome::ArrowIpc(_) | Outcome::Trailer(_)
            | Outcome::AuthorityUnregistered(_) | Outcome::IndexedPage(_) | Outcome::RegistryChanged(_)
            | Outcome::Registered(_) | Outcome::InterestRefused(_) | Outcome::Unregistered(_) | Outcome::Ended(_)
            | Outcome::Page(_) | Outcome::Restored(_) | Outcome::Refusal(_) => return Err(malformed()),
            Outcome::FloorsAdvanced(_) | Outcome::RetainedFloorAdvanced(_) | Outcome::WitnessInvalidated(_)
            | Outcome::AuthorityRegistered(_) | Outcome::AuthorityRenewed(_) => None,
        })
    }

    fn page(&mut self, page: &proto::RowChangePage) -> Result<Option<Notice>, Anomaly> {
        let (through, commits) = match read_page(self.id, page, self.after, 0, |interest| self.followed.get(&interest))? {
            Read::Gap => return Ok(Some(Notice::Broken(gap()))),
            Read::Loss(rebuild) => return Ok(Some(Notice::Ended(CursorEnd::Expired(rebuild)))),
            Read::Nothing => return Ok(None),
            Read::Page { through, commits } => (through, commits),
        };
        self.after = through.basis.version();
        let commits = commits.into_iter().map(|ChangeGroup { at, events }| ChangeGroup {
            at, events: events.into_iter().map(|change| InterestEvent { interest: change.interest, event: event(change) }).collect(),
        });
        Ok(Some(Notice::Page(InterestPage { through, commits: commits.collect() })))
    }
}

#[cfg(test)]
mod tests {
    use proto::{RefusalEffect, Reason, row_change_page::LeftOut as Left};
    use rtdb_changes::changes::LastRestore;

    use super::*;

    const ID: DatabaseId = DatabaseId([7; 16]);

    fn cursor(after: u64, interests: &[u64]) -> SharedCursor {
        SharedCursor {
            id: ID, after: Version(after), followed: interests.iter().map(|&id| (id, ChangeProjection::Full)).collect(),
            asked: interests.iter().copied().collect(),
        }
    }

    fn reply(outcome: Outcome) -> rtdb_adapter_api::v1::ChangesFrame {
        rtdb_adapter_api::v1::ChangesFrame { database_id: ID.0.to_vec().into(), outcome: Some(outcome), ..Default::default() }
    }

    fn registered(id: u64, after: u64) -> rtdb_adapter_api::v1::ChangesFrame {
        reply(Outcome::Registered(proto::InterestRegistered { id, after, ..Default::default() }))
    }

    fn page(after: u64, through: u64, left_out: Left) -> rtdb_adapter_api::v1::ChangesFrame {
        reply(Outcome::Page(proto::RowChangePage {
            after, left_out: Some(left_out),
            through: Some(proto::Cut { database_id: ID.0.to_vec().into(), position: Some(through), time_micros: Some(5) }),
            ..Default::default()
        }))
    }

    fn whole() -> Left { Left::NothingLeftOut(proto::Empty {}) }

    fn refusal(reason: Reason) -> proto::Refusal { proto::Refusal::new(reason, RefusalEffect::NotApplied) }

    #[test]
    fn an_interest_joins_where_the_feed_stands() {
        let mut feed = cursor(3, &[1, 2]);
        assert_eq!(feed.hear(registered(1, 3)), Some(Notice::Registered { id: 1, after: Version(3) }));
        assert!(matches!(feed.hear(page(3, 8, whole())), Some(Notice::Page(page)) if page.through.basis.position() == 8));
        assert_eq!(feed.hear(registered(2, 8)), Some(Notice::Registered { id: 2, after: Version(8) }));
        assert!(matches!(feed.hear(registered(2, 8)), Some(Notice::Failed(_))));
    }

    #[test]
    fn a_page_or_a_registration_away_from_the_cursor_breaks_the_feed() {
        assert!(matches!(cursor(3, &[1]).hear(registered(1, 4)), Some(Notice::Broken(_))));
        assert!(matches!(cursor(3, &[1]).hear(page(4, 6, whole())), Some(Notice::Broken(_))));
    }

    #[test]
    fn a_refused_interest_leaves_the_others_and_a_lapsed_authority_ends_the_feed() {
        let mut feed = cursor(3, &[1, 2]);
        let refused = reply(Outcome::InterestRefused(proto::InterestRefused { id: 1, refusal: Some(refusal(Reason::Unauthorized(Default::default()))) }));
        assert!(matches!(feed.hear(refused), Some(Notice::Refused { id: 1, .. })));
        assert_eq!(feed.hear(registered(2, 3)), Some(Notice::Registered { id: 2, after: Version(3) }));
        let lapsed = proto::InterestEnded { id: 2, refusal: Some(refusal(Reason::Unauthorized(Default::default()))) };
        assert!(matches!(feed.hear(reply(Outcome::Ended(lapsed))), Some(Notice::Broken(_))));
    }

    #[test]
    fn writer_turnover_reopens_at_the_same_cursor_without_ending_the_interest() {
        let mut feed = cursor(3, &[1]);
        feed.hear(registered(1, 3));
        let ended = proto::InterestEnded { id: 1, refusal: Some(refusal(Reason::WriterEpochStale(Default::default()))) };
        assert!(matches!(feed.hear(reply(Outcome::Ended(ended))), Some(Notice::Broken(_))));
        assert_eq!(feed.after, Version(3));
    }

    #[test]
    fn an_interest_that_ends_for_a_reason_of_its_own_leaves_the_others() {
        let mut feed = cursor(3, &[1, 2]);
        for id in [1, 2] { feed.hear(registered(id, 3)); }
        let ended = proto::InterestEnded { id: 1, refusal: Some(refusal(Reason::InvalidRequest(Default::default()))) };
        assert!(matches!(feed.hear(reply(Outcome::Ended(ended.clone()))), Some(Notice::Dropped { id: 1, .. })));
        assert!(matches!(feed.hear(page(3, 8, whole())), Some(Notice::Page(_))));
        assert_eq!(feed.hear(reply(Outcome::Unregistered(2))), Some(Notice::Unregistered { id: 2 }));
        assert!(matches!(feed.hear(reply(Outcome::Ended(ended))), Some(Notice::Failed(_))));
    }

    #[tokio::test(start_paused = true)]
    async fn a_ready_opening_error_wins_when_the_deadline_is_also_ready() {
        let patience = Duration::from_secs(3);
        let mut feed = SharedFeed::new(ID, Version(3), Arc::new(crate::test_clock::TestClock), patience, |_| {
            futures::future::ready(Err(malformed())).boxed()
        });
        tokio::time::advance(patience).await;
        assert!(matches!(feed.hear().await, Some(Notice::Failed(error)) if error.code == malformed().code));
    }

    #[tokio::test(start_paused = true)]
    async fn a_silent_opening_breaks_the_feed_at_its_deadline() {
        let patience = Duration::from_secs(3);
        let mut feed = SharedFeed::new(ID, Version(3), Arc::new(crate::test_clock::TestClock), patience, |_| {
            futures::future::pending().boxed()
        });
        let start = tokio::time::Instant::now();
        assert!(matches!(feed.hear().await, Some(Notice::Broken(error)) if error.code == answers::unanswered().code));
        assert_eq!(start.elapsed(), patience);
    }

    #[tokio::test]
    async fn a_command_past_the_room_of_the_feed_ends_it() {
        let (taken, commands) = futures::channel::oneshot::channel();
        let mut feed = SharedFeed::new(ID, Version(3), Arc::new(crate::test_clock::TestClock), Duration::from_secs(1), |rest| {
            let _ = taken.send(rest);
            futures::future::pending().boxed()
        });
        for id in 0..=COMMANDS_IN_FLIGHT as u64 { feed.unregister(id); }
        assert!(!feed.commands.is_closed(), "the sender has a place of its own");
        feed.unregister(100);
        assert_eq!(commands.await.unwrap().count().await, COMMANDS_IN_FLIGHT + 1);
    }

    #[test]
    fn a_restore_and_a_loss_end_the_cursor() {
        let restored = proto::ChangesRestored { cap: Some(4), at: Some(9), cap_time_micros: None };
        let restore = LastRestore { cap: Version(4), at: Version(9), cap_time: None };
        assert_eq!(cursor(5, &[]).hear(reply(Outcome::Restored(restored))), Some(Notice::Ended(CursorEnd::Restored(restore))));
        let told = cursor(3, &[1]).hear(page(3, 6, Left::LossUnrecorded(proto::Empty {})));
        assert!(matches!(told, Some(Notice::Ended(CursorEnd::Expired(rebuild))) if rebuild.at_least == Some(Version(6))));
    }
}
