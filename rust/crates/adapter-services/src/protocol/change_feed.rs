#[path = "change_feed_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod change_feed_step;

use std::sync::Arc;

use logkeeper_effects::WallTime;
use rtdb_database::delivery::cleared::Cleared;
use rtdb_typed_engine::read::ReadReport;

use super::{
    Verb,
    decode::data::DecodedChangesOpen,
    interests::{Admission, AuthorityHandle, InterestId, InterestIndex, WatchedWitness},
    ports::{Outcome, RowChangeResponse},
    proto,
    status::{RefusalVerbExt as _, attach_read_evidence, has_read_evidence},
};

/// The pages of a feed carry the positions, seals and evidence of the whole database, so its reader has to be granted every row.
pub fn require_every_row(scope: &rtdb_domain::scope::ScopeFilter) -> Outcome<()> {
    use rtdb_domain::scope::ScopeFilter;
    match scope {
        ScopeFilter::Unrestricted => Ok(()),
        ScopeFilter::PublicOnly | ScopeFilter::Scoped { .. } => {
            Err(proto::refusal::Reason::Unsupported(proto::refusal::Unsupported { feature: rtdb_trust::principal::ROW_VISIBILITY.into() }))
        }
    }
}

/// The memory one change feed's interests may hold, charged to its call's memory.
pub const CHANGE_FEED_BYTES: usize = change_feed_step::interest_budget();
/// The maximum encoded gRPC message on the public Data and Cell services.
pub const MAX_GRPC_MESSAGE_BYTES: usize = rtdb_wire::limits::MAX_MESSAGE_BYTES;
// The proofs of the feed read the bound as a number of their own.
const _: () = assert!(change_feed_step::message_limit() == MAX_GRPC_MESSAGE_BYTES);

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
    pub drain_through: Option<u64>,
}

impl<A> Clone for FeedRead<'_, A> {
    fn clone(&self) -> Self { *self }
}

impl<A> Copy for FeedRead<'_, A> {}

/// A page checked after the snapshot, or the interests whose authority lapsed.
pub enum FeedPage {
    Read(Cleared<RowChangeResponse>, WitnessAdvances),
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

/// A control reply or a batch from one checked page or floor observation.
pub enum FeedFrame {
    Control(proto::ChangesReply),
    Released(Cleared<Vec<proto::ChangesReply>>),
}

impl FeedFrame {
    /// A control reply contains no database answer.
    pub fn control(&self) -> Option<&proto::ChangesReply> {
        change_feed_step::control_reply(match self {
            Self::Control(reply) => change_feed_step::Frame::Control(reply),
            Self::Released(..) => change_feed_step::Frame::Released,
        })
    }
}

/// Whether the reply needs the page's authority and closure checks.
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

    /// Admits a credential independently of the feed opener and other handles.
    async fn admit_authority(&self, credential: &proto::InterestAuthority) -> Outcome<Admission<Self::Authority>>;

    /// A renewal must preserve the scope and admission constraints of the registered handle.
    fn same_authority(&self, previous: &Self::Authority, next: &Self::Authority) -> bool;

    async fn admit(&self, admission: &Admission<Self::Authority>, selection: &rtdb_typed_model::interest::Selection) -> Outcome<()>;

    async fn admit_keyed(
        &self, _admission: &Admission<Self::Authority>, _keyed: &rtdb_typed_model::changes::KeyedSelection,
    ) -> Outcome<()> {
        Err(proto::refusal::Reason::Unindexed(proto::Empty {}))
    }

    async fn admit_witness(
        &self, admission: &Admission<Self::Authority>, sealed: &[u8], positioned: bool, report: &ReadReport,
    ) -> Outcome<WatchedWitness>;

    async fn admit_indexed_selection(
        &self, admission: &Admission<Self::Authority>, selection: rtdb_typed_model::interest::IndexedSelection,
        basis: u64, positioned: bool, charge: &mut rtdb_budget::memory::MemoryReservation, report: &ReadReport,
    ) -> Outcome<WatchedWitness>;

    async fn admit_held_witness(
        &self, admission: &Admission<Self::Authority>, sealed: &[u8], positioned: bool,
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

    /// The database's restorable floors as `RestorableFloors` reads them, unsealed and admitted to no one: what the feed
    /// compares its advances with. `None` when the feed carries none (its listener serves no directory reads).
    async fn floors(&self) -> Outcome<Option<proto::RestorableFloors>>;

    /// Seals `floors` for the live interests whose own authority admits a `RestorableFloors` read of the database, and
    /// answers their ids in ascending order under each interest's own authority.
    /// No interest admitting, it answers none and leaves `floors` unsealed.
    async fn floors_for(&self, floors: &mut proto::RestorableFloors, interests: &InterestIndex<Self::Authority>) -> Option<Vec<InterestId>>;

    /// The current unsealed retained floor, if the listener serves directory reads.
    async fn retained_floor(&self) -> Outcome<Option<proto::RetainedFloor>>;

    /// Waits for the durable collected-before position to exceed `observed`.
    async fn retained_floor_advanced(&self, observed: u64) -> Outcome<proto::RetainedFloor>;

    /// Seals a retained-floor observation for the interests that admit it.
    /// A registration catch-up is delivered only to `registered`.
    async fn retained_floor_for(
        &self, retained: &mut proto::RetainedFloor, interests: &InterestIndex<Self::Authority>, registered: Option<InterestId>,
    ) -> Option<Vec<InterestId>>;
}

#[cfg(test)]
mod tests {
    use super::*;
    use proto::changes_reply::Outcome;
    use rtdb_domain::scope::ScopeFilter;

    #[test]
    fn only_a_database_wide_reader_can_observe_feed_positions() {
        assert!(require_every_row(&ScopeFilter::Unrestricted).is_ok());
        for scope in [ScopeFilter::PublicOnly, ScopeFilter::Scoped { labels: Default::default() }] {
            assert!(matches!(require_every_row(&scope), Err(proto::refusal::Reason::Unsupported(_))));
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
        assert!(!answer(Some(Outcome::Refusal(Default::default()))));
        assert!(!answer(Some(Outcome::AuthorityEnded(Default::default()))));
    }
}
