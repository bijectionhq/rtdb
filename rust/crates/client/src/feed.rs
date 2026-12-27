//! One open change feed, and what each of its replies means at the cursor.
use bytes::Bytes;
use futures::{StreamExt, stream};
use rtdb_adapter_api::{
    data::v1::{self as proto, changes_reply::Outcome, refusal::Reason},
    status,
    typed::{self, changes::{HostedChange, InterestChange}},
};
use rtdb_client_api::{ChangeEvent, ChangePage, Feed, Follow, Rebuild};
use rtdb_typed::changes::{ChangeGroup, LeftOut, page::{Admitted, InvalidPage, Window}};
use rtdb_value::{coord::{DatabaseId, Version}, error::{Anomaly, Kind, UnavailableKind}};
use tonic::{Request, Streaming, transport::Channel};

use crate::{FeedWindow, Registration, answers::{self, malformed}, credentials::{self, Chain}, retry::may_repeat};

mod feed_step;
use feed_step::{self as step, Act, Loss, Reply, Shown};

/// A feed carries one interest under one authority, so each has the first number.
const ONLY: u64 = 0;

/// What a reply is to the one who waits.
#[derive(Debug, PartialEq)]
pub(crate) enum Heard {
    Nothing,
    /// The interest is registered at the cursor, so every page from here on counts.
    Registered,
    Told(Feed),
    /// The feed ended or left something out. Another one at the same cursor can go on.
    Broken(Anomaly),
    Failed(Anomaly),
}

/// Where a feed stands.
struct Cursor {
    id: DatabaseId,
    follow: Follow,
    window: FeedWindow,
}

pub(crate) struct LiveFeed {
    cursor: Cursor,
    replies: Streaming<proto::ChangesReply>,
}

impl LiveFeed {
    pub(crate) async fn open(
        mut client: rtdb_adapter_api::DataClient<Channel>, id: DatabaseId, follow: &Follow, chain: Option<Chain>,
        address: impl Fn(&mut Request<stream::BoxStream<'static, proto::ChangesCommand>>), database: &str,
    ) -> Result<Self, Anomaly> {
        let commands = commands(id, database, follow, chain.as_ref().map(Chain::bytes).unwrap_or_default());
        // The feed lives for as long as its commands do not end.
        let mut request = Request::new(stream::iter(commands).chain(stream::pending()).boxed());
        credentials::admit(&mut request, chain.as_ref());
        address(&mut request);
        let replies = client.changes(request).await.map_err(answers::failed)?.into_inner();
        Ok(Self { cursor: Cursor { id, follow: follow.clone(), window: FeedWindow::new(follow.after.0, std::num::NonZeroUsize::MIN) }, replies })
    }

    /// Whether the feed goes on where `follow` does.
    pub(crate) fn serves(&self, follow: &Follow) -> bool { step::serves(self.cursor.window.ready(), self.cursor.follow == *follow) }

    /// Waits for one reply. Dropping the wait loses none.
    pub(crate) async fn hear(&mut self) -> Heard {
        match self.replies.message().await {
            Ok(Some(reply)) => self.cursor.hear(reply),
            Ok(None) => Heard::Broken(ended()),
            Err(status) => {
                let anomaly = answers::failed(status);
                let goes_on = may_repeat(&anomaly);
                lost(anomaly, goes_on)
            }
        }
    }
}

/// The end of a feed that another one can take up at the same cursor, or of one that none can.
fn lost(anomaly: Anomaly, goes_on: bool) -> Heard { if goes_on { Heard::Broken(anomaly) } else { Heard::Failed(anomaly) } }

fn missing(loss: Loss) -> Anomaly {
    match loss {
        Loss::Page => gap(),
        Loss::Feed => ended(),
    }
}

fn ended() -> Anomaly { Anomaly::from_code(Kind::Unavailable(UnavailableKind::Unavailable).code(), "The change feed ended") }

fn commands(id: DatabaseId, database: &str, follow: &Follow, capability_chain: Bytes) -> Vec<proto::ChangesCommand> {
    use proto::changes_command::Command;
    let command = |command| proto::ChangesCommand { command: Some(command) };
    vec![
        command(Command::Open(proto::ChangesOpen {
            database_id: Bytes::copy_from_slice(&id.0), database: database.to_owned(), after: follow.after.0,
            limit_groups: follow.limit_commits, until: Some(proto::changes_open::Until::of(None)), ..Default::default()
        })),
        typed::changes::register_authority(ONLY, proto::InterestAuthority { capability_chain, writer_epoch: None }),
        command(Command::RegisterInterest(proto::RegisterInterest {
            interest: Some(proto::Interest {
                id: Some(ONLY), target: Some(proto::interest::Target::Selection(typed::selection_to_wire(&follow.selection))),
            }),
            authority_handle: Some(ONLY),
        })),
    ]
}

/// Names what an outcome is to a feed of one interest under one authority.
fn reply_of(outcome: Outcome) -> Reply<proto::RowChangePage, proto::ChangesRestored, proto::Refusal> {
    match outcome {
        Outcome::Registered(proto::InterestRegistered { id, after, .. }) => Reply::Registered { id, after },
        Outcome::Page(page) => Reply::Page(page),
        Outcome::Restored(restored) => Reply::Restored(restored),
        Outcome::Refusal(refusal) => Reply::Ended(Some(refusal)),
        Outcome::InterestRefused(proto::InterestRefused { refusal, .. }) | Outcome::Ended(proto::InterestEnded { refusal, .. })
        | Outcome::AuthorityRefused(proto::AuthorityRefused { refusal, .. }) => Reply::Ended(refusal),
        Outcome::AuthorityEnded(proto::AuthorityEnded { refusal, .. }) => Reply::AuthorityEnded(refusal),
        Outcome::Unregistered(_) | Outcome::AuthorityUnregistered(_) => Reply::Unasked,
        Outcome::FloorsAdvanced(_) | Outcome::RetainedFloorAdvanced(_) | Outcome::WitnessInvalidated(_)
        | Outcome::CursorPinned(_) | Outcome::CursorPinLapsing(_) | Outcome::CursorAcknowledged(_)
        | Outcome::AuthorityRegistered(_) | Outcome::AuthorityRenewed(_) => Reply::Quiet,
    }
}

fn restored(restored: &proto::ChangesRestored) -> Heard {
    answers::restore(restored).map_or_else(Heard::Failed, |restore| Heard::Told(Feed::Restored(restore)))
}

impl Cursor {
    fn hear(&mut self, reply: proto::ChangesReply) -> Heard {
        if let Err(foreign) = answers::from_database(self.id, &reply.database_id) { return Heard::Failed(foreign); }
        let Some(outcome) = reply.outcome else { return Heard::Failed(malformed()) };
        self.apply(step::act(reply_of(outcome), ONLY, self.follow.after.0, self.window.ready()))
    }

    fn apply(&mut self, act: Act<proto::RowChangePage, proto::ChangesRestored, proto::Refusal>) -> Heard {
        match act {
            Act::Register => self.register(),
            Act::Read(page) => self.page(&page),
            Act::Restore(told) => restored(&told),
            Act::End(refusal) => self.end(refusal),
            Act::Break(loss) => Heard::Broken(missing(loss)),
            Act::Fail => Heard::Failed(malformed()),
            Act::Wait => Heard::Nothing,
        }
    }

    fn register(&mut self) -> Heard {
        match self.window.register(ONLY, self.follow.after.0) {
            Registration::Take => Heard::Registered,
            Registration::Reopen | Registration::Foreign => Heard::Failed(malformed()),
        }
    }

    fn end(&self, refusal: Option<proto::Refusal>) -> Heard {
        let Some(refusal) = refusal else { return Heard::Failed(malformed()) };
        match answers::expired(self.id, &refusal) {
            Ok(Some(rebuild)) => return Heard::Told(Feed::Expired(rebuild)),
            Ok(None) => {}
            Err(unreadable) => return Heard::Failed(unreadable),
        }
        let anomaly = status::refused(&refusal);
        // An erase of an ancestor passed the read of the feed.
        let overtaken = matches!(refusal.reason, Some(Reason::ReadOvertaken(_)));
        let goes_on = step::goes_on(overtaken, may_repeat(&anomaly));
        lost(anomaly, goes_on)
    }

    fn page(&mut self, page: &proto::RowChangePage) -> Heard { self.read(page).unwrap_or_else(Heard::Failed) }

    /// What the page covers, or None where it does not follow the cursor.
    fn admitted(&self, page: &proto::RowChangePage) -> Result<Option<Admitted>, Anomaly> {
        let window = Window { after: self.follow.after.0, through: None, groups: self.follow.limit_commits };
        match typed::changes::admit_page(page, window, None, None) {
            Ok(admitted) => Ok(Some(admitted)),
            Err(InvalidPage::Window) => Ok(None),
            Err(_) => Err(malformed()),
        }
    }

    fn read(&mut self, page: &proto::RowChangePage) -> Result<Heard, Anomaly> {
        let Some(admitted) = self.admitted(page)? else { return Ok(Heard::Broken(gap())) };
        let through = answers::cut(self.id, page.through.as_ref().ok_or_else(malformed)?)?;
        let whole = typed::changes::left_out(page).map_err(|_| malformed())? == LeftOut::Nothing;
        let shown = step::shown(whole, admitted.advances);
        if let Shown::Rebuild = shown {
            return Ok(Heard::Told(Feed::Expired(Rebuild { at_least: Some(through.basis.version()), last_restore: None })));
        }
        let projection = &self.follow.selection.projection;
        let groups = typed::changes::from_wire_untyped(page, |interest| step::asked(interest, ONLY, projection)).map_err(|_| malformed())?;
        if let Shown::Nothing = shown { return Ok(Heard::Nothing); }
        self.follow.after = Version(admitted.complete_through);
        let commits = groups.into_iter().map(|ChangeGroup { at, events }| ChangeGroup { at, events: events.into_iter().map(event).collect() });
        Ok(Heard::Told(Feed::Page(ChangePage { through, commits: commits.collect() })))
    }
}

fn gap() -> Anomaly { Anomaly::from_code(Kind::Unavailable(UnavailableKind::Unavailable).code(), "The change feed left out a page") }

fn event(InterestChange { change, replaced, .. }: InterestChange) -> ChangeEvent {
    match change {
        HostedChange::Row(change) => ChangeEvent::of_row(change, replaced),
        HostedChange::ErasedRange { table, place, id, end } => ChangeEvent::ErasedRange { table, place, id, end },
        HostedChange::ErasedAddress { table } | HostedChange::ErasedUnnamed { table } => ChangeEvent::Unnamed { table },
    }
}

#[cfg(test)]
mod tests {
    use proto::{RefusalEffect, refusal, row_change_page::LeftOut as Left};
    use rtdb_typed::{changes::LastRestore, interest::{ChangeProjection, Selection}, model::TableName};
    use rtdb_value::timestamp::Timestamp;

    use super::*;

    const ID: DatabaseId = DatabaseId([7; 16]);

    fn cursor(after: u64) -> Cursor {
        let selection = Selection {
            table: TableName::new("app", "notes").unwrap(), places: Default::default(), families: Default::default(), filter: None,
            projection: ChangeProjection::Full,
        };
        Cursor { id: ID, follow: Follow { selection, after: Version(after), limit_commits: 0 }, window: FeedWindow::new(after, std::num::NonZeroUsize::MIN) }
    }

    fn reply(outcome: Outcome) -> proto::ChangesReply {
        proto::ChangesReply { database_id: ID.0.to_vec().into(), outcome: Some(outcome), ..Default::default() }
    }

    fn registered(after: u64) -> proto::ChangesReply {
        reply(Outcome::Registered(proto::InterestRegistered { id: ONLY, after, ..Default::default() }))
    }

    fn page(after: u64, through: u64, left_out: Left) -> proto::ChangesReply {
        reply(Outcome::Page(proto::RowChangePage {
            after, left_out: Some(left_out),
            through: Some(proto::Cut { database_id: ID.0.to_vec().into(), position: Some(through), time_micros: Some(5) }),
            ..Default::default()
        }))
    }

    fn whole() -> Left { Left::NothingLeftOut(proto::Empty {}) }

    fn through(heard: Heard) -> u64 {
        match heard {
            Heard::Told(Feed::Page(page)) => page.through.basis.position(),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn pages_follow_one_another_from_the_registration_on() {
        let mut cursor = cursor(3);
        assert_eq!(cursor.hear(page(3, 4, whole())), Heard::Nothing);
        assert_eq!(cursor.hear(registered(3)), Heard::Registered);
        assert_eq!(through(cursor.hear(page(3, 5, whole()))), 5);
        assert_eq!(through(cursor.hear(page(5, 9, whole()))), 9);
        assert_eq!(cursor.follow.after, Version(9));
    }

    #[test]
    fn a_duplicate_registration_cannot_restart_a_live_cursor() {
        let mut cursor = cursor(3);
        assert_eq!(cursor.hear(registered(3)), Heard::Registered);
        assert!(matches!(cursor.hear(registered(3)), Heard::Failed(_)));
        assert_eq!(cursor.follow.after, Version(3));
    }

    #[test]
    fn a_page_that_was_missed_breaks_the_feed_and_keeps_the_cursor() {
        let mut late = cursor(3);
        assert!(matches!(late.hear(registered(4)), Heard::Broken(_)));
        let mut skipped = cursor(3);
        skipped.hear(registered(3));
        assert!(matches!(skipped.hear(page(4, 6, whole())), Heard::Broken(_)));
        assert_eq!(skipped.follow.after, Version(3));
    }

    #[test]
    fn a_page_with_a_loss_is_read_again_and_never_shown() {
        let mut cursor = cursor(3);
        cursor.hear(registered(3));
        let rebuild = Rebuild { at_least: Some(Version(6)), last_restore: None };
        assert_eq!(cursor.hear(page(3, 6, Left::LossUnrecorded(proto::Empty {}))), Heard::Told(Feed::Expired(rebuild)));
    }

    #[test]
    fn a_restore_and_an_end_reach_the_caller() {
        let restored = proto::ChangesRestored { cap: Some(4), at: Some(9), cap_time_micros: Some(2) };
        let restore = LastRestore { cap: Version(4), at: Version(9), cap_time: Some(Timestamp(2)) };
        assert_eq!(cursor(3).hear(reply(Outcome::Restored(restored))), Heard::Told(Feed::Restored(restore)));
        let refused = |reason| reply(Outcome::Refusal(proto::Refusal::new(reason, RefusalEffect::NotApplied)));
        assert!(matches!(cursor(3).hear(refused(Reason::ReadOvertaken(proto::Empty {}))), Heard::Broken(_)));
        assert!(matches!(cursor(3).hear(refused(Reason::UnknownTable(refusal::UnknownTable::default()))), Heard::Failed(_)));
    }

    #[test]
    fn a_reply_of_another_database_ends_the_feed() {
        let foreign = proto::ChangesReply { database_id: vec![8; 16].into(), ..registered(3) };
        assert!(matches!(cursor(3).hear(foreign), Heard::Failed(_)));
    }
}
