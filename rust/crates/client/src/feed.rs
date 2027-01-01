//! One open change feed, and what each of its replies means at the cursor.
use bytes::Bytes;
use futures::{StreamExt, stream};
use rtdb_adapter_api::{
    v1::{changes_frame::Outcome, tables::{self as proto, Reason}},
    typed::{self, changes::{HostedChange, InterestChange}},
};
use rtdb_client_api::{ChangeEvent, ChangePage, Feed, Follow, Rebuild};
use rtdb_changes::{
    changes::{page::{InvalidPage, Window}, ChangeGroup, LeftOut},
    interest::{ChangeProjection, Selection},
};
use rtdb_storage_encoding::coord::{DatabaseId, Version};
use rtdb_value::error::{Anomaly, Kind, UnavailableKind};
use tonic::{Request, Streaming, transport::Channel};

use crate::{FeedWindow, Registration, answers::{self, malformed}, credentials::{self, BearerToken}, retry::may_repeat};

mod feed_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod feed_w41_step;
mod shared;
pub(crate) use shared::SharedFeed;
use feed_step::{self as step, Act, Loss, Reply, Shown};
use feed_w41_step::{Missed, missed};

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

pub(crate) type Commands = stream::BoxStream<'static, rtdb_adapter_api::v1::ChangesRequest>;

/// How a feed begins, whatever it follows.
pub(crate) struct Opening<'a> {
    pub(crate) id: DatabaseId,
    pub(crate) database: &'a str,
    pub(crate) after: Version,
    pub(crate) limit_commits: u32,
}

impl Opening<'_> {
    /// Opens a feed under one authority, which has the first number, and sends `rest` after that.
    pub(crate) fn send(
        self, mut client: rtdb_adapter_api::RtdbClient<Channel>, token: Option<BearerToken>, address: impl FnOnce(&mut Request<Commands>), rest: Commands,
    ) -> futures::future::BoxFuture<'static, Result<Streaming<rtdb_adapter_api::v1::ChangesFrame>, Anomaly>> {
        let open = rtdb_adapter_api::v1::ChangesRequest { command: Some(rtdb_adapter_api::v1::changes_request::Command::Open(proto::ChangesOpen {
            database_id: Bytes::copy_from_slice(&self.id.0), database: self.database.to_owned(), after: self.after.0,
            limit_groups: self.limit_commits, until: Some(proto::changes_open::Until::of(None)), ..Default::default()
        })) };
        let authority = typed::changes::register_authority(ONLY, proto::InterestAuthority::default());
        let mut request = Request::new(stream::iter([open, authority]).chain(rest).boxed());
        credentials::admit(&mut request, token.as_ref());
        address(&mut request);
        Box::pin(async move {
            Ok(client.changes(request).await.map_err(answers::failed)?.into_inner())
        })
    }
}

fn registration(id: u64, selection: &Selection) -> rtdb_adapter_api::v1::ChangesRequest {
    rtdb_adapter_api::v1::ChangesRequest { command: Some(rtdb_adapter_api::v1::changes_request::Command::RegisterInterest(proto::RegisterInterest {
        interest: Some(proto::Interest { id: Some(id), target: Some(proto::interest::Target::Selection(typed::selection_to_wire(selection))) }),
        authority_handle: Some(ONLY),
    })) }
}

/// Where a feed stands.
struct Cursor {
    id: DatabaseId,
    follow: Follow,
    window: FeedWindow,
}

pub(crate) struct LiveFeed {
    cursor: Cursor,
    replies: Streaming<rtdb_adapter_api::v1::ChangesFrame>,
}

impl LiveFeed {
    pub(crate) fn open(
        client: rtdb_adapter_api::RtdbClient<Channel>, id: DatabaseId, follow: &Follow, token: Option<BearerToken>,
        address: impl FnOnce(&mut Request<Commands>), database: &str,
    ) -> futures::future::BoxFuture<'static, Result<Self, Anomaly>> {
        let opening = Opening { id, database, after: follow.after, limit_commits: follow.limit_commits };
        // The feed lives for as long as its commands do not end.
        let rest = stream::iter([registration(ONLY, &follow.selection)]).chain(stream::pending()).boxed();
        let sent = opening.send(client, token, address, rest);
        let follow = follow.clone();
        Box::pin(async move {
            let replies = sent.await?;
            Ok(Self { cursor: Cursor { id, follow: follow.clone(), window: FeedWindow::new(follow.after.0, std::num::NonZeroUsize::MIN) }, replies })
        })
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

/// Names what an outcome is to a feed of one interest under one authority.
fn reply_of(outcome: Outcome) -> Reply<proto::RowChangePage, proto::ChangesRestored, proto::Refusal> {
    match outcome {
        Outcome::Registered(proto::InterestRegistered { id, after, .. }) => Reply::Registered { id, after },
        Outcome::Page(page) => Reply::Page(page),
        Outcome::Restored(restored) => Reply::Restored(restored),
        Outcome::Refusal(refusal) => Reply::Ended(Some(refusal)),
        standing => standing_of(standing),
    }
}

/// Names what an outcome says of the standing of the interest or of its authority. [`reply_of`] takes every other one that a feed
/// can be told.
fn standing_of(outcome: Outcome) -> Reply<proto::RowChangePage, proto::ChangesRestored, proto::Refusal> {
    match outcome {
        Outcome::InterestRefused(proto::InterestRefused { refusal, .. })
        | Outcome::AuthorityRefused(proto::AuthorityRefused { refusal, .. }) => Reply::Ended(refusal),
        // An authority that lapses ends its interest first and itself after that. A fresh one can go on.
        Outcome::Ended(proto::InterestEnded { refusal, .. }) | Outcome::AuthorityEnded(proto::AuthorityEnded { refusal, .. }) => {
            Reply::AuthorityEnded(refusal)
        }
        Outcome::Registered(_) | Outcome::Page(_) | Outcome::Restored(_) | Outcome::Refusal(_)
        | Outcome::Unregistered(_) | Outcome::AuthorityUnregistered(_) | Outcome::IndexedPage(_) | Outcome::RegistryChanged(_)
        | Outcome::ArrowIpc(_) | Outcome::Trailer(_) => Reply::Unasked,
        Outcome::FloorsAdvanced(_) | Outcome::RetainedFloorAdvanced(_) | Outcome::WitnessInvalidated(_)
        | Outcome::AuthorityRegistered(_) | Outcome::AuthorityRenewed(_) => Reply::Quiet,
    }
}

fn restored(restored: &proto::ChangesRestored) -> Heard {
    answers::restore(restored).map_or_else(Heard::Failed, |restore| Heard::Told(Feed::Restored(restore)))
}

impl Cursor {
    fn hear(&mut self, reply: rtdb_adapter_api::v1::ChangesFrame) -> Heard {
        if let Err(foreign) = answers::from_database(self.id, &reply.database_id) { return Heard::Failed(foreign); }
        let Some(outcome) = reply.outcome else { return Heard::Failed(malformed()) };
        self.apply(step::act(reply_of(outcome), ONLY, self.follow.after.0, self.window.ready()))
    }

    fn apply(&mut self, act: Act<proto::RowChangePage, proto::ChangesRestored, proto::Refusal>) -> Heard {
        match act {
            Act::Register => self.register(),
            Act::Read(page) => self.page(&page),
            Act::Restore(told) => restored(&told),
            Act::End(refusal) => end(self.id, refusal),
            kept => unmoved(kept),
        }
    }

    fn register(&mut self) -> Heard {
        match self.window.register(ONLY, self.follow.after.0) {
            Registration::Take => Heard::Registered,
            Registration::Reopen | Registration::Foreign => Heard::Failed(malformed()),
        }
    }

    fn page(&mut self, page: &proto::RowChangePage) -> Heard {
        let projection = &self.follow.selection.projection;
        let read = read_page(self.id, page, self.follow.after, self.follow.limit_commits, |interest| step::asked(interest, ONLY, projection));
        match read {
            Err(anomaly) => Heard::Failed(anomaly),
            Ok(Read::Gap) => Heard::Broken(gap()),
            Ok(Read::Loss(rebuild)) => Heard::Told(Feed::Expired(rebuild)),
            Ok(Read::Nothing) => Heard::Nothing,
            Ok(Read::Page { through, commits }) => Heard::Told(Feed::Page(self.advance(through, commits))),
        }
    }

    /// Moves the cursor to the end of a page.
    fn advance(&mut self, through: rtdb_client_api::Cut, commits: Vec<ChangeGroup<InterestChange>>) -> ChangePage {
        let after = std::mem::replace(&mut self.follow.after, through.basis.version());
        let commits = commits.into_iter().map(|ChangeGroup { at, events }| ChangeGroup { at, events: events.into_iter().map(event).collect() });
        ChangePage { after, through, commits: commits.collect() }
    }
}

/// What an act is that neither moves the cursor nor reads what the reply carries. [`Cursor::apply`] carries out the others.
fn unmoved<P, R, F>(act: Act<P, R, F>) -> Heard {
    match act {
        Act::Wait => Heard::Nothing,
        Act::Break(loss) => Heard::Broken(missing(loss)),
        Act::Fail | Act::Register | Act::Read(_) | Act::Restore(_) | Act::End(_) => Heard::Failed(malformed()),
    }
}

/// What a refusal of the whole feed is to the one who waits.
fn end(id: DatabaseId, refusal: Option<proto::Refusal>) -> Heard {
    let Some(refusal) = refusal else { return Heard::Failed(malformed()) };
    match answers::expired(id, &refusal) {
        Ok(Some(rebuild)) => Heard::Told(Feed::Expired(rebuild)),
        Ok(None) => turned_away(&refusal),
        Err(unreadable) => Heard::Failed(unreadable),
    }
}

/// What a refusal of the whole feed is that leaves its cursor good.
fn turned_away(refusal: &proto::Refusal) -> Heard {
    let anomaly = answers::rejection(refusal);
    // An erase of an ancestor passed the read of the feed.
    let overtaken = matches!(refusal.reason(), Some(Reason::ReadOvertaken(_)));
    let goes_on = step::goes_on(overtaken, may_repeat(&anomaly));
    lost(anomaly, goes_on)
}

/// A page against the cursor of its feed.
enum Read {
    /// It does not start at the cursor.
    Gap,
    /// It states that it leaves something out.
    Loss(Rebuild),
    /// It ends where it starts.
    Nothing,
    Page { through: rtdb_client_api::Cut, commits: Vec<ChangeGroup<InterestChange>> },
}

fn read_page<'p>(
    id: DatabaseId, page: &proto::RowChangePage, after: Version, limit_commits: u32, projection: impl Fn(u64) -> Option<&'p ChangeProjection>,
) -> Result<Read, Anomaly> {
    let window = Window { after: after.0, through: None, groups: limit_commits };
    let admitted = match typed::changes::admit_page(page, window, None, None) {
        Ok(admitted) => admitted,
        Err(invalid) => return not_admitted(invalid),
    };
    let through = rtdb_client_api::Cut::from(answers::cut(id, page.through.as_ref().ok_or_else(malformed)?)?);
    let whole = typed::changes::left_out(page).map_err(|_| malformed())? == LeftOut::Nothing;
    let shown = step::shown(whole, admitted.advances);
    if let Shown::Rebuild = shown {
        return Ok(Read::Loss(Rebuild { at_least: Some(through.basis.version()), last_restore: None }));
    }
    let commits = typed::changes::from_wire_untyped(page, projection).map_err(|_| malformed())?;
    Ok(if let Shown::Nothing = shown { Read::Nothing } else { Read::Page { through, commits } })
}

fn not_admitted(invalid: InvalidPage) -> Result<Read, Anomaly> {
    match missed(matches!(invalid, InvalidPage::Window)) {
        Missed::Gap => Ok(Read::Gap),
        Missed::Malformed => Err(malformed()),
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
    use rtdb_changes::changes::LastRestore;
    use rtdb_schema::model::TableName;
    use rtdb_value::timestamp::Timestamp;

    use super::*;

    const ID: DatabaseId = DatabaseId([7; 16]);

    fn cursor(after: u64) -> Cursor {
        let selection = Selection {
            table: TableName::new("app", "notes").unwrap(), partition_in: Default::default(), partition_prefixes: Default::default(), filter: None,
            projection: ChangeProjection::Full,
        };
        Cursor { id: ID, follow: Follow { selection, after: Version(after), limit_commits: 0 }, window: FeedWindow::new(after, std::num::NonZeroUsize::MIN) }
    }

    fn reply(outcome: Outcome) -> rtdb_adapter_api::v1::ChangesFrame {
        rtdb_adapter_api::v1::ChangesFrame { database_id: ID.0.to_vec().into(), outcome: Some(outcome), ..Default::default() }
    }

    fn registered(after: u64) -> rtdb_adapter_api::v1::ChangesFrame {
        reply(Outcome::Registered(proto::InterestRegistered { id: ONLY, after, ..Default::default() }))
    }

    fn page(after: u64, through: u64, left_out: Left) -> rtdb_adapter_api::v1::ChangesFrame {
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
        let Heard::Told(Feed::Page(last)) = cursor.hear(page(5, 9, whole())) else { panic!("a page") };
        assert_eq!((last.after, last.through.basis.version()), (Version(5), Version(9)));
        assert_eq!(last.through.timestamp, rtdb_value::timestamp::Timestamp(5));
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
    fn an_authority_that_lapses_breaks_a_live_feed_and_refuses_one_that_never_stood() {
        let refusal = || Some(proto::Refusal::new(Reason::Unauthorized(Default::default()), RefusalEffect::NotApplied));
        let lapsed = || reply(Outcome::Ended(proto::InterestEnded { id: ONLY, refusal: refusal() }));
        let mut live = cursor(3);
        live.hear(registered(3));
        assert!(matches!(live.hear(lapsed()), Heard::Broken(_)));
        assert!(matches!(cursor(3).hear(lapsed()), Heard::Failed(_)));
    }

    #[test]
    fn a_reply_of_another_database_ends_the_feed() {
        let foreign = rtdb_adapter_api::v1::ChangesFrame { database_id: vec![8; 16].into(), ..registered(3) };
        assert!(matches!(cursor(3).hear(foreign), Heard::Failed(_)));
    }
}
