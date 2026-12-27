#[path = "change_feed_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod change_feed_step;

use std::sync::Arc;

use rtdb_adapter_api::typed as typed_wire;
use rtdb_auth::AnswerRelease;
use bijection_effects::WallTime;
use rtdb_database::delivery::cleared::Cleared;
use rtdb_history::history_pin::{CursorPinCommand, CursorPinGrant};
use rtdb_typed::read::ReadReport;

use super::{
    Verb,
    decode::data::DecodedChangesOpen,
    interests::{Admission, AuthorityHandle, InterestId, InterestIndex, WatchedWitness},
    ports::{Outcome, RowChangeResponse},
    proto,
    status::{FeedPin, RefusalVerbExt as _, attach_read_evidence, ends_feed, has_read_evidence, requested_pin},
};

/// These feed envelopes include positions and evidence for the entire database.
///
/// The refusal also keeps a reader of labels from learning of an erase. The answer at the end of a feed does not tell it
/// (`FeedEnd::Anew`), but three things that a feed does would. Whoever admits a reader of labels here closes all three first:
/// 1. A `through` that the reader chooses finds the page at which the feed ends.
/// 2. An opening with `holds_nothing` passes an erase and passes no lost history, so the two causes come apart.
/// 3. An end at an erase takes a read, and an end at the floor takes none, so their times differ.
pub fn require_feed_visibility(scope: &rtdb_value::scope::ScopeFilter) -> Outcome<()> {
    use change_feed_step::Audience;
    use rtdb_value::scope::ScopeFilter;
    let audience = match scope {
        ScopeFilter::PublicOnly => Audience::PublicOnly,
        ScopeFilter::Unrestricted => Audience::Unrestricted,
        ScopeFilter::Scoped { .. } => Audience::Scoped,
    };
    if !change_feed_step::raw_feed(audience) {
        return Err(proto::refusal::Reason::Unsupported(proto::refusal::Unsupported { feature: rtdb_principal::ROW_VISIBILITY.into() }));
    }
    Ok(())
}

/// The memory one change feed's interests may hold, charged to its call's memory.
pub const CHANGE_FEED_BYTES: usize = change_feed_step::interest_budget();
/// The maximum encoded gRPC message on the public Data and Cell services.
pub const MAX_GRPC_MESSAGE_BYTES: usize = change_feed_step::message_limit();

pub fn feed_item_bytes_refusal(
    position: proto::refusal::feed_item_position::Position, limit: usize,
) -> proto::refusal::Reason {
    proto::refusal::Reason::LimitExceeded(proto::refusal::LimitExceeded {
        kind: proto::refusal::LimitKind::PageBytes.into(),
        limit: change_feed_step::wire_limit(limit),
        feed_item: Some(proto::refusal::FeedItemPosition { position: change_feed_step::offending_position(position) }),
    })
}

/// The memory scope of one change feed under its call's `memory`.
pub fn change_feed_memory(memory: &Arc<rtdb_budget::memory::MemoryBudget>) -> Arc<rtdb_budget::memory::MemoryBudget> {
    memory.scope_with_limit(CHANGE_FEED_BYTES)
}

/// The refusal of a registration past [`CHANGE_FEED_BYTES`].
pub fn change_feed_bytes_refusal() -> proto::refusal::Reason {
    proto::refusal::Reason::Overloaded(proto::refusal::Overloaded {
        dimension: proto::refusal::OverloadDimension::ChangeFeedBytes as i32,
    })
}

/// One page read of a live change feed: its interests, each under its own authority, its position (the page's
/// exclusive cursor) and its open, which names the group limit and the seal each page carries.
pub struct FeedRead<'a, A> {
    pub interests: &'a InterestIndex<A>,
    pub after: u64,
    pub after_event: Option<&'a proto::ChangeEventPosition>,
    pub open: &'a DecodedChangesOpen,
    pub witness_after: Option<u64>,
    /// The head when the feed opened, for an opener who held nothing then.
    pub holds_nothing_at: Option<u64>,
    pub drain_through: Option<u64>,
}

impl<A> Clone for FeedRead<'_, A> {
    fn clone(&self) -> Self { *self }
}

impl<A> Copy for FeedRead<'_, A> {}

/// A live feed's page read: the page or restore marker its interests read, with the joint release every live interest's
/// own authority minted for it after its snapshot, and the closure check it passed after its read; or the live interests whose own authority no longer held before the
/// read or after its snapshot, each with the refusal its check met, in which case nothing of the read is delivered.
pub enum FeedPage {
    Read(Cleared<RowChangeResponse>, WitnessAdvances, AnswerRelease),
    /// No new owner cut is yet certified. Keep the cursor and poll again on an advance.
    Waiting,
    Lapsed(Vec<(InterestId, proto::Refusal)>),
    AuthorityLapsed(Vec<(AuthorityHandle, proto::refusal::Reason)>),
}

impl FeedPage {
    pub fn lapsed(interests: Vec<(InterestId, proto::refusal::Reason)>) -> Self {
        let mut replies = Vec::with_capacity(interests.len());
        for (id, reason) in interests {
            let (id, reason, handed_off) = change_feed_step::lapse(id, reason);
            let refusal = proto::Refusal::for_verb(Verb::Changes, reason, handed_off);
            change_feed_step::append_lapse(&mut replies, id, refusal);
        }
        Self::Lapsed(replies)
    }
}

pub fn changes_read_refusal(
    reason: proto::refusal::Reason, report: &ReadReport,
) -> proto::Refusal {
    let mut refusal = proto::Refusal::for_verb(Verb::Changes, reason, true);
    let evidence = report.evidence();
    if has_read_evidence(evidence.cover.is_some(), evidence.registry_covers.len()) {
        if let Err(error) = attach_read_evidence(&mut refusal, evidence) {
            return proto::Refusal::for_verb(Verb::Changes, super::status::reason_for_anomaly(&error), true);
        }
    }
    refusal
}

/// [`changes_read_refusal`] of a refusal that ends the feed, which speaks for the feed's cursor pin too.
pub(crate) fn feed_read_refusal(pin: FeedPin, reason: proto::refusal::Reason, report: &ReadReport) -> proto::Refusal {
    ends_feed(pin, changes_read_refusal(reason, report))
}

/// The cursor pin that `command` asks the writer for.
pub(crate) fn pin_asked(command: &proto::ChangesCommand) -> FeedPin {
    use proto::changes_command::Command;
    requested_pin(match &command.command {
        Some(Command::Open(open)) => open.cursor_pin_id,
        None | Some(Command::RegisterInterest(_) | Command::Unregister(_) | Command::AcknowledgeCursor(_)
            | Command::RegisterAuthority(_) | Command::RenewAuthority(_) | Command::UnregisterAuthority(_)) => None,
    })
}

/// One step of a change feed's stream: a control reply, which carries no row, cut or witness state, or the replies one
/// page or floor observation produced, released together by the joint release its interests' authorities minted for that read.
pub enum FeedFrame {
    Control(proto::ChangesReply),
    Released(Cleared<Vec<proto::ChangesReply>>, AnswerRelease),
}

impl FeedFrame {
    /// The reply as the stream would carry it, when it needs no release.
    pub fn control(&self) -> Option<&proto::ChangesReply> {
        change_feed_step::control_reply(match self {
            Self::Control(reply) => change_feed_step::Frame::Control(reply),
            Self::Released(..) => change_feed_step::Frame::Released,
        })
    }
}

/// Whether `reply` carries rows, a cut, floor evidence or witness state read under the interests' authorities, which only a release
/// lets into the feed's stream.
pub fn answers(reply: &proto::ChangesReply) -> bool {
    use change_feed_step::Event;
    use proto::changes_reply::Outcome;
    change_feed_step::requires_release(match &reply.outcome {
        None => Event::Missing,
        Some(Outcome::Page(_) | Outcome::IndexedPage(_) | Outcome::RegistryChanged(_)) => Event::Page,
        Some(Outcome::Refusal(_)) => Event::Refusal,
        Some(Outcome::Restored(_)) => Event::Restored,
        Some(Outcome::Registered(_)) => Event::Registered,
        Some(Outcome::InterestRefused(_)) => Event::InterestRefused,
        Some(Outcome::Unregistered(_)) => Event::Unregistered,
        Some(Outcome::Ended(_)) => Event::Ended,
        Some(Outcome::FloorsAdvanced(_)) => Event::FloorsAdvanced,
        Some(Outcome::RetainedFloorAdvanced(_)) => Event::RetainedFloorAdvanced,
        Some(Outcome::WitnessInvalidated(_)) => Event::WitnessInvalidated,
        Some(Outcome::CursorPinned(_)) => Event::CursorPinned,
        Some(Outcome::CursorPinLapsing(_)) => Event::CursorPinLapsing,
        Some(Outcome::CursorAcknowledged(_)) => Event::CursorAcknowledged,
        Some(Outcome::AuthorityRegistered(_)) => Event::AuthorityRegistered,
        Some(Outcome::AuthorityRenewed(_)) => Event::AuthorityRenewed,
        Some(Outcome::AuthorityRefused(_)) => Event::AuthorityRefused,
        Some(Outcome::AuthorityUnregistered(_)) => Event::AuthorityUnregistered,
        Some(Outcome::AuthorityEnded(_)) => Event::AuthorityEnded,
    })
}

#[derive(Default)]
pub struct WitnessAdvances {
    pub observed: Option<u64>,
    pub invalidated: Vec<proto::WitnessInvalidated>,
    pub stable: Vec<(InterestId, Option<super::interests::Recheck>)>,
}

/// The ports of a live change feed on the database its call is bound to. The call's own credentials opened the feed and
/// authorise nothing after: each interest reads under the authority its port admitted for it alone.
#[async_trait::async_trait]
pub trait ChangeFeedPort: Send + Sync + 'static {
    /// The authority one interest is admitted, read and delivered under.
    type Authority: Send + Sync + 'static;

    fn monotonic(&self) -> Arc<dyn bijection_effects::Monotonic>;


    fn cursor_account(&self, account: &rtdb_adapter_api::typed::FeedPinAccount) -> std::result::Result<rtdb_history::history_pin::PinAccount, proto::refusal::Reason>;

    async fn update_cursor_pin(&self, id: u64, command: CursorPinCommand) -> Outcome<CursorPinGrant>;

    /// Admits a credential independently of the feed opener and other handles.
    async fn admit_authority(&self, credential: &proto::InterestAuthority) -> Outcome<Admission<Self::Authority>>;

    /// A renewal must preserve the scope and admission constraints of the registered handle.
    fn same_authority(&self, previous: &Self::Authority, next: &Self::Authority) -> bool;

    async fn admit(&self, admission: &Admission<Self::Authority>, selection: &rtdb_typed::interest::Selection) -> Outcome<()>;

    async fn admit_keyed(
        &self, _admission: &Admission<Self::Authority>, _rows: &typed_wire::changes::keyed::KeyedRows,
        _after: rtdb_typed::changes::WriterChangeCursor,
    ) -> Outcome<rtdb_typed::changes::lanes::Lane<rtdb_typed::changes::WriterChangeCursor>> {
        Err(proto::refusal::Reason::Unindexed(proto::Empty {}))
    }

    async fn admit_witness(
        &self, admission: &Admission<Self::Authority>, sealed: &[u8], positioned: bool, report: &ReadReport,
    ) -> Outcome<WatchedWitness>;

    async fn admit_indexed_selection(
        &self, admission: &Admission<Self::Authority>, selection: rtdb_typed::interest::IndexedSelection,
        basis: u64, positioned: bool, charge: &mut rtdb_budget::memory::MemoryReservation, report: &ReadReport,
    ) -> Outcome<WatchedWitness>;

    async fn admit_held_witness(
        &self, admission: &Admission<Self::Authority>, sealed: &[u8], recipe: Option<&[u8]>, positioned: bool,
        charge: &mut rtdb_budget::memory::MemoryReservation, report: &ReadReport,
    ) -> Outcome<WatchedWitness>;

    /// One page of `read`, from one snapshot of the head, each interest's events read as its own scope reads them:
    /// each active authority is checked before the read and again after the snapshot it answers from. Failure is
    /// answered [`FeedPage::AuthorityLapsed`] in place of the page.
    async fn page(&self, read: FeedRead<'_, Self::Authority>) -> Outcome<FeedPage>;

    /// Observes a watched advance or a feed boundary beyond the current cursor.
    async fn advanced(&self, read: FeedRead<'_, Self::Authority>, witnessed: Option<u64>) -> Outcome<()>;

    /// Resolves at wall time `at`, when a live interest's authority lapses; at once for a time already past.
    async fn lapse(&self, at: WallTime);

    /// Observes the database's writer raising its restorable floor above the position `observed`, including a raise
    /// before the call, and answers the raised position.
    async fn floor_raised(&self, observed: u64) -> Outcome<u64>;

    /// The applied head of the source that every later page of the feed is read from. No later page is read below it.
    async fn applied_head(&self) -> Outcome<u64>;

    /// The database's restorable floors as `RestorableFloors` reads them, unsealed and admitted to no one: what the feed
    /// compares its advances with. `None` when the feed carries none (its listener serves no directory reads).
    async fn floors(&self) -> Outcome<Option<proto::RestorableFloors>>;

    /// Seals `floors` for the live interests whose own authority admits a `RestorableFloors` read of the database, and
    /// answers their ids, ascending, with their joint release: an advance is delivered under each interest's own authority, never the opener's.
    /// No interest admitting, it answers none and leaves `floors` unsealed.
    async fn floors_for(&self, floors: &mut proto::RestorableFloors, interests: &InterestIndex<Self::Authority>) -> Option<(Vec<InterestId>, AnswerRelease)>;

    /// The current unsealed retained floor, if the listener serves directory reads.
    async fn retained_floor(&self) -> Outcome<Option<proto::RetainedFloor>>;

    /// Waits for the durable collected-before position to exceed `observed`.
    async fn retained_floor_advanced(&self, observed: u64) -> Outcome<proto::RetainedFloor>;

    /// Seals and returns the ids and joint release of the interests admitting this retained-floor observation.
    /// A registration catch-up is delivered only to `registered`.
    async fn retained_floor_for(
        &self, retained: &mut proto::RetainedFloor, interests: &InterestIndex<Self::Authority>, registered: Option<InterestId>,
    ) -> Option<(Vec<InterestId>, AnswerRelease)>;
}

#[cfg(test)]
mod tests {
    use super::*;
    use proto::changes_reply::Outcome;
    use rtdb_value::scope::ScopeFilter;

    #[test]
    fn only_a_database_wide_reader_can_observe_feed_positions() {
        assert!(require_feed_visibility(&ScopeFilter::Unrestricted).is_ok());
        for scope in [ScopeFilter::PublicOnly, ScopeFilter::Scoped { labels: Default::default() }] {
            assert!(matches!(require_feed_visibility(&scope), Err(proto::refusal::Reason::Unsupported(_))));
        }
    }

    #[test]
    fn a_witness_or_floor_observation_needs_the_same_release_as_a_page() {
        let answer = |outcome| answers(&proto::ChangesReply { outcome, ..Default::default() });
        for outcome in [
            Outcome::Page(Default::default()), Outcome::Restored(Default::default()),
            Outcome::FloorsAdvanced(Default::default()), Outcome::RetainedFloorAdvanced(Default::default()),
            Outcome::WitnessInvalidated(Default::default()),
            Outcome::IndexedPage(Default::default()), Outcome::RegistryChanged(Default::default()),
        ] {
            assert!(answer(Some(outcome)));
        }
        assert!(!answer(None));
        assert!(!answer(Some(Outcome::CursorPinned(Default::default()))));
        assert!(!answer(Some(Outcome::Refusal(Default::default()))));
        assert!(!answer(Some(Outcome::AuthorityEnded(Default::default()))));
    }
}
