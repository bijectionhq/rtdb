//! The roles of Logkeeper's log one database is written and read through, bound to the database's address.

use std::sync::Arc;

use bytes::Bytes;
use logkeeper_contract::{
    BatchSeal, Birth, Checkpoint, CheckpointEvidence, Clock, ClockBounds, Digest32, EndCause, Ending, FeedKey,
    FenceCertificate, Head, HeadReads, HeadVersion, Heads, EvidenceVerifier, LogId, LogRef, LossCertificate, LossEvidence, Lsn, Maintenance, NamedCheckpoint, Next, QuorumFenceOutcome, ReadResult, Refusal, ResealFailed,
    ScopeId, SealEnvelope, SealSends, SealSettlement, Sealed, SealedCut, SegmentGenesis, SegmentId, SegmentKeyObservationError, SegmentKeyRetirement, SegmentKeys, SegmentReads, SegmentRef, UnknownCause, Versioned, WriteError, WriteResult, Writer, root_digest,
};
use rtdb_domain::{names::{CellName, DomainName}, placement::{DbRef, PoolId, Scope}};
use rtdb_value::error::{Anomaly, Result};
use rtdb_value::coord::WriterEpoch;
use logkeeper_contract::{RetirementInventory, UnretiredSegmentPage};
use rtdb_value::counter::next_u64;
use rtdb_value::tighter_limit::tighter_limit;
use uuid::Uuid;

use crate::CellLimits;
use rtdb_history::row_deadline::RowDeadlineRoots;
use crate::deadline::{RootsStep};
use crate::given_up::GivenUp;
use crate::parked_root::ParkedRoot;
use crate::proven_root::{ProvenRoot, RootedCheckpoint};
use crate::scoped_head::{ControlBasis, EvidenceDigest, EvidenceKind, HeadObservation, RecordedCut, RegisterInput, RestoreClaim, RestoreTurn, ScopedHeadRegisters, ScopedHeads, check_seal_predecessor};
use crate::staged::Staged;
use crate::terminal::LogEnding;
use crate::unborn::{RetireUnborn, RetireUnbornOutcome};
use rtdb_frame_evidence::unborn::UnbornFenceReceipt;
use crate::head_annex::{Control, ControlKind, HeadAnnex};
use crate::log_address;
use crate::append_capacity::AppendCapacity;
use rtdb_domain::region_answer::{RegionAnswer, RegionServed, admit_region};
use crate::recovery_history::SegmentShipper;
use crate::served::ClaimKeeper;

/// Compare-and-set attempts an annex change makes over the heads competing annex writes leave before answering Busy.
pub(crate) const MAX_ANNEX_RETRY: usize = 16;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod boundary_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod change_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod database_scope_w31_step;
mod dead_keys;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod end_step;
mod head_acts;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod head_acts_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod history_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod key_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod older_keys;
mod pool_clocks;
pub(crate) use pool_clocks::PoolClocks;
use database_scope_w31_step::{FenceRequest, Reroute};
pub use key_step::GoneKey;
pub use head_acts::HeadActs;
use head_acts::Route;
pub(crate) mod keeper_release;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod keeper_release_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod release_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod walk_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod whole_chain;
pub use crate::scoped_head::{DepartingKeeper, DepartureCursor};
pub use keeper_release::{MemberReleased, RecordedStoreDestruction, SegmentKeepers};
pub(crate) use keeper_release_step::refuting_keeper;
use keeper_release::OwnKeepers;
pub use crate::release_evidence::HistoryGivenUp;
mod terminal_segments;
pub use terminal_segments::{EndedLog, TerminalSegment, TerminalSegments};

/// Domain-scoped retirement observation of one segment's wrapping key `K_S` in the key home.
///
/// Only [`SegmentKeyState::Tombstoned`] is positive retirement evidence with full regional
/// durability (both key-home replicas hold the canonical tombstone).
/// [`SegmentKeyState::Live`], [`SegmentKeyState::Missing`], [`SegmentKeyState::Unsettled`]
/// and [`SegmentKeyState::Inaccessible`] prove nothing retired.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SegmentKeyState {
    /// A live segment-key object is still present in the key home (`K_S` is live under any
    /// pool of the database's storage domain; observed without unwrapping or leasing `K_S`).
    Live,
    /// Neither a live key nor a tombstone exists in any replica (`SegmentKeyRetirement::Absent`);
    /// absence is never a tombstone.
    Missing,
    /// Primary holds the canonical tombstone, while secondary does not yet hold it
    /// (`SegmentKeyRetirement::Unsettled`: one-region partial write). Not regionally retired;
    /// callers must keep retirement work pending and retry settlement.
    Unsettled,
    /// The key home or key envelope could not be verified (retry/busy, conflict, outage,
    /// denied, corrupt, replica divergence, or cross-domain/invalid request).
    Inaccessible(Refusal),
    /// Positive retirement evidence with full regional durability
    /// (`SegmentKeyRetirement::Retired`): both key-home replicas hold the canonical tombstone.
    Tombstoned,
}

impl SegmentKeyState {
    /// Whether this observation is positive retirement evidence with full regional durability
    /// (`K_S` is tombstoned in both replicas).
    pub const fn is_tombstoned(&self) -> bool {
        matches!(self, Self::Tombstoned)
    }

    /// Whether retirement landed on primary only and has not settled in secondary yet.
    pub const fn is_unsettled(&self) -> bool {
        matches!(self, Self::Unsettled)
    }

    /// The refusal carried by an [`SegmentKeyState::Inaccessible`] observation, if any.
    pub fn refusal(&self) -> Option<Refusal> {
        match self {
            Self::Inaccessible(refusal) => Some(refusal.clone()),
            Self::Live | Self::Missing | Self::Unsettled | Self::Tombstoned => None,
        }
    }

    fn told(&self) -> key_step::Key {
        match self {
            Self::Live => key_step::Key::Live,
            Self::Missing => key_step::Key::Missing,
            Self::Unsettled => key_step::Key::Unsettled,
            Self::Tombstoned => key_step::Key::Tombstoned,
            Self::Inaccessible(_) => key_step::Key::Unread,
        }
    }

    /// Whether the key is gone after a deletion or a reconciliation. A state that can't be read stops the sweep.
    fn retired(self) -> Result<bool> {
        match (key_step::after(self.told()), self) {
            (key_step::After::Refused, Self::Inaccessible(refusal)) => Err(crate::log_error(refusal)),
            (after, _) => Ok(matches!(after, key_step::After::Retired)),
        }
    }
}

/// Unified retirement probe outcome shared by writer failover (`walk_through`) and parked-segment
/// retirement (`probe_parked_retirement`).
///
/// Only [`SegmentRetirementProbe::Tombstoned`] is positive retirement evidence.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SegmentRetirementProbe {
    /// Positive retirement evidence: `K_S` is tombstoned in the key home.
    /// `opened` is `Some` when keepers still described the segment's genesis so a caller inspecting
    /// older predecessors (defending against out-of-order drops) can continue walking.
    Tombstoned { opened: Option<SegmentRef> },
    /// Keepers described the segment and `K_S` is not positively tombstoned.
    /// The caller holds `segment` to execute or defer the covered drop.
    Undropped { segment: SegmentRef, key: SegmentKeyState },
    /// `K_S` is not positively tombstoned (even after rechecking for a concurrent tombstone), and
    /// keepers did not return the segment's genesis.
    /// The caller must record durable, actionable outstanding work or fail closed.
    Unresolved { key: SegmentKeyState, keeper: Option<Refusal> },
}

enum SealedProbe {
    Deferred,
    Read(Option<Refusal>),
}

impl SegmentRetirementProbe {
    fn observed(key: SegmentKeyState, opened: Option<SegmentRef>, keeper: Option<Refusal>) -> Self {
        match (key_step::probed(key.told(), opened.is_some()), opened) {
            (key_step::Probe::Dropped, opened) => Self::Tombstoned { opened },
            (key_step::Probe::Undropped, Some(segment)) => Self::Undropped { segment, key },
            (key_step::Probe::Undropped | key_step::Probe::Unresolved, _) => Self::Unresolved { key, keeper },
        }
    }

    /// Converts an unresolved probe into a typed refusal, preserving key-home `Inaccessible`
    /// refusals and retryable keeper refusals without mapping a missing/punctured genesis with a
    /// live/missing key to `Refusal::NotFound` (`UNKNOWN_DATABASE`).
    pub fn unresolved_refusal(key: &SegmentKeyState, keeper: Option<&Refusal>) -> Refusal {
        let later = keeper.filter(|refusal| matches!(refusal, Refusal::Unreachable | Refusal::Busy));
        let keepers = if later.is_some() { key_step::Keepers::Later } else { key_step::Keepers::Other };
        match key_step::unresolved(key.told(), keepers) {
            key_step::Unresolved::Key => match key.refusal() { Some(refusal) => refusal, None => Refusal::Unreachable },
            key_step::Unresolved::Busy => Refusal::Busy,
            key_step::Unresolved::Keepers => match later { Some(refusal) => refusal.clone(), None => Refusal::Unreachable },
            key_step::Unresolved::Unreachable => Refusal::Unreachable,
        }
    }
}

/// What the chain below a checked head says of the segment holding one position. No answer is proof that a segment is gone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HeldSegment {
    /// The head's own segment, which its writer still appends to.
    Open,
    Sealed,
    /// No keeper describes a segment between the head and the position.
    Undescribed,
}

/// Authentic keeper or key-home evidence explaining why a required history range is explicitly lost.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HistoryLossEvidence {
    /// A quorum of the segment's genesis members answered `NotFound` (wiped or uncreated) without a covering
    /// checkpoint or drop tombstone.
    QuorumMissing { segment: SegmentId },
    /// A quorum of the segment's keepers holds tombstones under a wrapping key `K_S` the key home has not retired
    /// (Logkeeper's `Refusal::Lapsed`, decided by `logkeeper_law::tombstone_cause`): the keepers' lease on the segment
    /// ended (K6(b)) and no drop covers it, so the chain is severed above the requested position.
    Lapsed { segment: SegmentId },
}

/// Explicit, typed history loss derived strictly from quorum-authenticated keeper and key-home evidence
/// (never from transient outages or minority misses).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HistoryLoss {
    pub from: Lsn,
    pub to: Lsn,
    pub evidence: HistoryLossEvidence,
}

impl HistoryLoss {
    pub fn into_anomaly(self) -> Anomaly {
        Anomaly::from_code(
            crate::errors::HISTORY_LOST,
            format!("History in [{}..={}] is explicitly lost ({:?})", self.from.0, self.to.0, self.evidence),
        )
        .with_context("from", self.from.0.into())
        .with_context("to", self.to.0.into())
    }

    pub fn into_refusal(self) -> Refusal {
        Refusal::JudgeRefused {
            code: crate::errors::HISTORY_LOST.name.to_owned(),
            detail: format!("History in [{}..={}] is explicitly lost ({:?})", self.from.0, self.to.0, self.evidence),
        }
    }
}

/// Authentic evidence proving a history position is covered by a verified checkpoint or root and legitimately
/// released from keepers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HistoryRelease {
    /// The position lies at or below a verified root or checkpoint boundary named by the head or genesis predecessor.
    /// It says nothing of a key: an empty segment under such a boundary can still have a live one.
    BeforeChain { through: Lsn },
    /// Keepers reported a valid minimum `Trimmed { base }` (`base > at`), admitted only under a verified checkpoint
    /// covering `base - 1`.
    Trimmed { through: Lsn },
    /// A fenced segment holds quorum keeper tombstones AND a positively tombstoned
    /// wrapping key `K_S` in the key home, proving `admit_drop` took a covering named checkpoint through `end`.
    Dropped { segment: SegmentId, through: Lsn },
}

/// What a checked head's predecessor chain establishes for one requested position `at`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HistoryHolding {
    /// Directly held by this verified segment (`segment.genesis.base <= at`). `end` is `Some(end)` for a fenced or
    /// sealed segment and `None` for the open segment.
    Segment { segment: SegmentRef, end: Option<Lsn> },
    /// Released from keepers under authentic checkpoint, trim, or positive drop evidence.
    Released(HistoryRelease),
    /// Explicit, typed history loss derived from quorum-authenticated keeper and key-home evidence.
    Lost(HistoryLoss),
}

impl HistoryHolding {
    pub fn segment(&self) -> Option<&SegmentRef> {
        match self {
            Self::Segment { segment, .. } => Some(segment),
            Self::Released(_) | Self::Lost(_) => None,
        }
    }

    pub fn into_segment(self) -> Option<(SegmentRef, Option<Lsn>)> {
        match self {
            Self::Segment { segment, end } => Some((segment, end)),
            Self::Released(_) | Self::Lost(_) => None,
        }
    }

    /// Returns `Ok(Some(..))` if held by a segment, `Ok(None)` ONLY if legitimately released under authentic
    /// checkpoint/trim/drop evidence, and `Err(HISTORY_LOST)` on explicit typed loss.
    pub fn into_segment_or_loss(self) -> Result<Option<(SegmentRef, Option<Lsn>)>> {
        match self {
            Self::Segment { segment, end } => Ok(Some((segment, end))),
            Self::Released(_) => Ok(None),
            Self::Lost(loss) => Err(loss.into_anomaly()),
        }
    }
}

/// Result of reading a batch seal or frame batch at `at` from a checked head's history.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HistoryRead<T> {
    /// Authentic seal or batch verified directly from keepers.
    Held(T),
    /// Position lies above the segment's committed/sealed end (not yet committed or past end).
    Uncommitted,
    /// Released from keepers under authentic checkpoint, trim, or positive drop evidence.
    Released(HistoryRelease),
    /// Explicit, typed history loss derived from quorum-authenticated keeper and key-home evidence.
    Lost(HistoryLoss),
}

impl<T> HistoryRead<T> {
    pub fn map<U>(self, f: impl FnOnce(T) -> U) -> HistoryRead<U> {
        match self {
            Self::Held(value) => HistoryRead::Held(f(value)),
            Self::Uncommitted => HistoryRead::Uncommitted,
            Self::Released(release) => HistoryRead::Released(release),
            Self::Lost(loss) => HistoryRead::Lost(loss),
        }
    }

    /// Returns `Ok(Some(v))` if held, `Ok(None)` ONLY if uncommitted or legitimately released, and
    /// `Err(HISTORY_LOST)` on explicit typed loss.
    pub fn into_option_or_loss(self) -> Result<Option<T>> {
        match self {
            Self::Held(value) => Ok(Some(value)),
            Self::Uncommitted | Self::Released(_) => Ok(None),
            Self::Lost(loss) => Err(loss.into_anomaly()),
        }
    }
}

/// Maximum pre-barrier residual orphan keys retired in one live writer drop pass.
pub const MAX_RESIDUAL_ORPHAN_DELETES_PER_PASS: usize = 16;

/// Maximum unretired segment keys retired in one terminal disposal pass.
pub const MAX_TERMINAL_KEY_DELETES_PER_PASS: usize = 64;

/// Maximum raw segment-key entries inspected per bounded discovery page in live pre-barrier and
/// terminal key sweeps.
pub const MAX_KEY_DISCOVERY_PAGE: usize = 64;

/// Selection budget for one live key page, matching Logkeeper's orphan sweep.
const KEY_DISCOVERY_BUDGET: std::time::Duration = std::time::Duration::from_secs(30);

/// Bounded outcome of one pre-barrier residual key retirement pass behind a positively tombstoned
/// and keeper-purged barrier segment.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PreBarrierRetirement {
    /// Segment keys that were durably tombstoned and confirmed regionally retired in this pass.
    pub retired: Vec<SegmentId>,
    /// Exclusive lexicographic cursor for the next bounded pass (`None` when the sweep reached the
    /// end of the database's segment-key namespace under this scope).
    pub next_after: Option<SegmentId>,
    /// Whether additional pre-barrier candidate keys, unsettled tombstones, or uninspected pages
    /// remain for a subsequent bounded pass.
    pub more_remaining: bool,
    /// True ONLY when a two-region reconciliation port checked this page without missing-port blind
    /// spots and every eligible candidate/unsettled key in this page settled cleanly.
    pub reconciliation_complete: bool,
    /// The deadline of [`DatabaseLog::segment_key_lease_deadline`] read AFTER retiring `retired` (`Some`
    /// whenever `!retired.is_empty()`).
    pub lease_deadline: Option<crate::WitnessedDeadline>,
}

/// Bounded outcome of one paginated terminal key-sweep pass for a checked [`EndedLog`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TerminalKeySweepPage {
    /// Segment keys that were durably tombstoned and confirmed regionally retired in this pass.
    pub retired: Vec<SegmentId>,
    /// Exclusive lexicographic cursor for the next bounded pass (`None` once the page reached the
    /// end of the database's segment-key namespace cleanly).
    pub next_after: Option<SegmentId>,
    /// Whether any retirement or remaining unretired key was observed on this page.
    pub saw_work: bool,
    /// True only when the key authority checked both regions for this page.
    pub reconciliation_complete: bool,
}

/// Progress of one bounded pass through an ended node's own log.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NodeKeySweep {
    Clean,
    Restart,
    Continue { after: SegmentId, saw_work: bool },
}

impl TerminalKeySweepPage {
    fn pass(&self) -> change_step::Pass {
        change_step::Pass {
            both_regions: self.reconciliation_complete, key_seen: self.saw_work, follows: self.next_after.is_some(),
        }
    }
}

/// Verified barrier segment behind which strictly pre-barrier keys may be retired.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PurgedBarrier {
    pub segment: SegmentId,
    pub base: Lsn,
    pub end: Lsn,
}

/// Sealed destructive-pass authorization binding every required safety premise for
/// [`DatabaseLog::retire_pre_barrier_keys`]: exact database and domain, verified covering
/// [`Checkpoint`] backed by a published root (or parked head chain), active `drop_limit` hold,
/// positively regionally tombstoned and keeper-purged barrier (`Tombstoned { opened: None }`),
/// freshly observed public `Head::Open` authority (excluding a sealed or an ended head),
/// complete live walked segment chain across pools, and automatic protection of birth, restore,
/// checkpoint-referenced, barrier, and held extents.
///
/// Constructible ONLY through [`DatabaseLog::authorize_pre_barrier_retirement`].
#[derive(Debug)]
pub struct PreBarrierAuthorization {
    observed: HeadObservation,
    database: Uuid,
    domain: DomainName,
    barrier: PurgedBarrier,
    /// The verified published checkpoint that covers `drop_limit`.
    coverage: Checkpoint,
    /// The cut below which the writer released its history.
    drop_limit: Lsn,
    reachability: LiveSegmentReachability,
    /// Logkeeper's admission of the keys older than every segment the head needs above `drop_limit`.
    covered: logkeeper_contract::CoveredKeys,
}

impl PreBarrierAuthorization {
    pub fn barrier(&self) -> PurgedBarrier {
        self.barrier
    }

    pub fn head_segment(&self) -> SegmentId {
        self.reachability.head_segment
    }

    pub fn head_version(&self) -> HeadVersion {
        self.reachability.head_version
    }

    pub fn drop_limit(&self) -> Lsn {
        self.drop_limit
    }

    pub fn reachability(&self) -> &LiveSegmentReachability {
        &self.reachability
    }
}

/// Segments a seated open head reaches or the host still names. Logkeeper decides which keys are older than the chain it
/// needs. This set withholds those of them that a walk, a checkpoint, the birth, a restore or a hold names.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LiveSegmentReachability {
    pub head_segment: SegmentId,
    pub head_version: HeadVersion,
    pub protected: std::collections::BTreeSet<SegmentId>,
}

fn walk_predecessor_place(
    segment: &SegmentRef, places: &std::collections::BTreeMap<SegmentId, usize>,
) -> Option<usize> {
    match &segment.genesis.predecessor {
        logkeeper_contract::Predecessor::Segment { id, .. } => places.get(id).copied(),
        logkeeper_contract::Predecessor::Checkpoint(cp) => places.get(&cp.genesis().id()).copied(),
        _ => None,
    }
}

/// Consume exactly the authenticated links from the installed head to the
/// last described parent. Equal bases on successive empty links are legal.
fn complete_walk(
    verifier: &dyn EvidenceVerifier,
    head: &SegmentGenesis, live: &[SegmentRef], retired: &[SegmentRef], parent: &SegmentRef,
) -> bool {
    use crate::segment_continuity::SegmentContinuation;
    let segments: Vec<&SegmentRef> = live.iter().chain(retired).collect();
    let mut places = std::collections::BTreeMap::new();
    for (place, segment) in segments.iter().enumerate() {
        let valid = crate::scope_step::complete_walk_entry_valid(
            segment.consistent(), segment.log_ref().same_log(&head.log_ref), places.insert(segment.id, place).is_some(),
        );
        if !valid { return false; }
    }
    let Some(top) = live.iter().position(|segment| &segment.genesis == head) else { return false };
    let Some(oldest) = segments.iter().position(|segment| *segment == parent) else { return false };
    let below: Vec<Option<usize>> = segments.iter().map(|segment| walk_predecessor_place(segment, &places)).collect();
    whole_chain::whole(top, oldest, &below, |above, older| {
        segments[above].genesis.continuation_of(&segments[older].genesis, None, Some(verifier)).is_ok()
    }).is_some()
}

impl LiveSegmentReachability {
    /// Internal constructor used by [`DatabaseLog::authorize_pre_barrier_retirement`] (and unit tests).
    /// Returns `None` unless `head.value` is `Head::Open`.
    pub(crate) fn from_walked(
        head: &Versioned<Head>,
        walked_live: &[SegmentRef],
        walked_tombstoned: &[SegmentRef],
        extra_protected: impl IntoIterator<Item = SegmentId>,
    ) -> Option<Self> {
        let Head::Open { genesis, .. } = &head.value else {
            return None;
        };
        let head_segment = genesis.id();
        let chain: Vec<_> = std::iter::once(walked(genesis, head_segment))
            .chain(walked_live.iter().chain(walked_tombstoned).map(|segment| walked(&segment.genesis, segment.id))).collect();
        let more: Vec<u128> = extra_protected.into_iter().map(|segment| segment.0).collect();
        let protected = older_keys::protected(&chain, &more).into_iter().map(SegmentId).collect();
        Some(Self { head_segment, head_version: head.version, protected })
    }

    pub fn protects(&self, segment: SegmentId) -> bool {
        self.protected.contains(&segment)
    }
}

/// The segment and the one that a checkpoint inside its link names.
fn walked(genesis: &SegmentGenesis, id: SegmentId) -> older_keys::Walked {
    older_keys::Walked { id: id.0, names: checkpoint_named(&genesis.predecessor).map(|checkpoint| checkpoint.genesis().id().0) }
}

/// The checkpoint that a link names. It names one at most.
fn checkpoint_named(predecessor: &logkeeper_contract::Predecessor) -> Option<&Checkpoint> {
    match predecessor {
        logkeeper_contract::Predecessor::Empty { .. } => None,
        logkeeper_contract::Predecessor::Checkpoint(checkpoint) => Some(checkpoint),
        logkeeper_contract::Predecessor::Segment { checkpoint, .. } => checkpoint.as_deref(),
    }
}

/// What the newest certified cut of an enrolled cell covers of one database, as its node last observed it. A later cut
/// covers more, so an old observation overstates what a loss costs and never understates it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RegionCoverage {
    /// The covered version. `None` when no certified cut holds the database. The limit counts from it also while an erase
    /// keeps the image from being imported, since an erase never stops the writes.
    pub covered: Option<u64>,
    /// The version of an erase of whole rows that keeps every import from accepting the image. A loss then brings nothing back.
    pub open_erase: Option<u64>,
    /// The covered cut holds whatever was committed by this time of the keepers. `None` when no certified cut holds the database.
    pub census_us: Option<i64>,
    /// How many versions above the covered one a user write may take. `None` admits every write.
    pub limit: Option<std::num::NonZeroU64>,
}

impl RegionCoverage {
    /// The version and the census time that a loss of the region leaves, each `None` where it leaves nothing of the database.
    pub fn recoverable(&self) -> (Option<u64>, Option<i64>) {
        end_step::left_by_a_loss(self.open_erase.is_some(), self.covered, self.census_us)
    }
}

/// Whether the local process may still write in its cell.
pub trait CellWriteFence: Send + Sync {
    fn check(&self, cell: &CellName) -> logkeeper_contract::BoxFuture<'_, ReadResult<()>>;

    /// The keeper wall instant past which no keeper may accept an append this fence allowed, so that a process that
    /// pauses after [`Self::check`] is refused. `None` when the fence bounds no append.
    fn append_ceiling(&self) -> Option<i64> { None }

    /// Whether a node may answer reads in a cell enrolled in regional recovery. `None` when the fence holds no such
    /// enrollment, so that no replacement of the cell exists or can be made.
    fn region(&self) -> Option<RegionAnswer> { None }

    /// What a loss of the region would leave of `database` ([`crate::uncovered`]). `None` when the cell ships no
    /// recovery image, so that a loss leaves nothing.
    fn coverage(&self, _database: Uuid) -> Option<RegionCoverage> { None }
}

/// Refuses every read of a cell that another region replaced, or that may have been replaced since its node last reached the
/// recovery witness ([`rtdb_domain::region_answer`]). A cell without regional recovery always passes.
fn require_region(fence: Option<&dyn CellWriteFence>) -> Result<RegionServed> {
    admit_region(fence.and_then(|fence| fence.region())).map_err(|refused| match refused {
        RegionAnswer::Replaced => Anomaly::from_code(
            crate::errors::REGION_REPLACED, "Another region replaced this cell; its databases answer no read here",
        ),
        RegionAnswer::Unwitnessed | RegionAnswer::Served => Anomaly::from_code(
            crate::errors::REGION_UNWITNESSED, "The recovery witness did not answer in time, so this cell may have been replaced",
        ),
    })
}

/// Regional acknowledgement for one exact segment key.
pub struct RegionalSegmentDrop {
    db: DbRef,
    segment: SegmentId,
}

impl RegionalSegmentDrop {
    /// Segment keys share a domain across moves. The roster retains its original pool.
    pub(crate) fn covers(&self, db: &DbRef, segment: SegmentId) -> bool {
        database_scope_w31_step::acknowledges(self.db.same_database(db), self.segment.0, segment.0)
    }
}

/// What a park does to the control section of the head.
enum Selection {
    Kept,
    /// An empty one is the default standing.
    Standing(Bytes),
    Move(Control),
}

impl Selection {
    /// Whether the control that the park selects is a standing. `None` where it selects none.
    fn standing(&self) -> Option<bool> {
        match self {
            Self::Kept => None,
            Self::Standing(_) => Some(true),
            Self::Move(_) => Some(false),
        }
    }
}

/// An exact Resume retry returns the original installed head without issuing a writer capability.
pub enum ResumeSeat {
    Installed { head: Versioned<Head>, writer: Box<dyn logkeeper_contract::Writer> },
    Replayed(Versioned<Head>),
}

/// Production handles carry the installation register of their Logkeeper client.
/// Only an in-memory fixture may operate without an installation directory.
#[derive(Clone)]
enum HeadAuthority {
    Scoped(Arc<ScopedHeadRegisters>),
    #[cfg(any(test, feature = "test-fixtures"))]
    UnregisteredFixture,
}

impl HeadAuthority {
    fn scoped(&self) -> Option<&Arc<ScopedHeadRegisters>> {
        match self {
            Self::Scoped(registers) => Some(registers),
            #[cfg(any(test, feature = "test-fixtures"))]
            Self::UnregisteredFixture => None,
        }
    }
}

/// Logkeeper selects a private view by database, including after a pool move.
/// Copy that selection with every role that can observe it. A sibling uses
/// public reads for its own database and retains the turn if it returns
/// to the original database through the same pool.
#[derive(Clone)]
struct LogView {
    heads: HeadActs,
    head_reads: Arc<dyn HeadReads>,
    segments: Arc<dyn SegmentReads>,
    maintenance: Arc<dyn Maintenance>,
    native: Option<Arc<logkeeper::Log>>,
    registers: HeadAuthority,
    restore: Option<RestoreTurn>,
}

/// Immutable view of the authority and address bound by [`PoolLog`].
/// Only the log owns the binding. Field reads borrow it through shared dereference.
#[derive(Clone)]
#[non_exhaustive]
pub struct PoolLogBinding {
    pub clock: Arc<dyn Clock>,
    pub verifier: Arc<dyn EvidenceVerifier>,
    /// The cell's limits written under.
    pub limits: CellLimits,
    /// Routing address. Use [`PoolLog::routed_to`] to change pools. Keeper authority is bound independently.
    pub scope: Scope,
}

impl std::ops::Deref for PoolLog {
    type Target = PoolLogBinding;
    fn deref(&self) -> &Self::Target { &self.binding }
}

/// One pool's log, as one node holds it: the roles of the pool's log handle, the verifier every head read through
/// it is checked under, and the cell's limits its databases are written under.
///
/// ```compile_fail,E0616
/// fn bypass(log: &rtdb_log::PoolLog) {
///     let _ = &log.view.maintenance;
/// }
/// ```
///
/// ```compile_fail,E0616
/// fn replace(log: &mut rtdb_log::PoolLog, other: &rtdb_log::PoolLog) {
///     log.view = other.view.clone();
/// }
/// ```
///
/// ```compile_fail,E0616
/// fn replace_writer(log: &mut rtdb_log::PoolLog, other: &rtdb_log::PoolLog) {
///     log.view.heads = other.view.heads.clone();
/// }
/// ```
///
/// ```compile_fail,E0594
/// fn replace_limits(log: &mut rtdb_log::PoolLog, other: &rtdb_log::PoolLog) {
///     log.limits = other.limits.clone();
/// }
/// ```
///
/// ```compile_fail,E0594
/// fn replace_clock(log: &mut rtdb_log::PoolLog, other: &rtdb_log::PoolLog) {
///     log.clock = other.clock.clone();
/// }
/// ```
///
/// ```compile_fail,E0594
/// fn replace_verifier(log: &mut rtdb_log::PoolLog, other: &rtdb_log::PoolLog) {
///     log.verifier = other.verifier.clone();
/// }
/// ```
///
/// ```compile_fail,E0594
/// fn replace_scope(log: &mut rtdb_log::PoolLog, other: &rtdb_log::PoolLog) {
///     log.scope = other.scope.clone();
/// }
/// ```
#[derive(Clone)]
pub struct PoolLog {
    view: LogView,
    pub(crate) segment_keys: Arc<dyn SegmentKeys>,
    pub(crate) monotonic: Arc<dyn logkeeper_effects::Monotonic>,
    binding: PoolLogBinding,
    append_capacity: Option<Arc<AppendCapacity>>,
    recovery: Option<SegmentShipper>,
    /// Bound to the node's original cell and pool. Rechecked against the current address.
    own_keepers: Option<OwnKeepers>,
    cell_write_fence: Option<Arc<dyn CellWriteFence>>,
    /// Every route on this tier looks up its own pool in the same X-7 registry.
    clocks: Arc<PoolClocks>,
    /// Measures this host's wall clock at each round. Only a serving node sets it.
    pub(crate) wall_gap: Option<Arc<crate::wall_gap::WallGap>>,
    /// Who keeps what this process served from unended tails: one per process, given by [`Self::for_node`].
    claims: ClaimKeeper,
}

use crate::clock_envelope::ClockEnvelope;

/// What the head register says about the loss of one database. No head is its own answer: it says neither lost nor kept.
enum LossRead {
    Lost(crate::lost_end::LostEnd),
    NotLost,
    NoHead,
}

impl PoolLog {
    #[cfg(any(test, feature = "test-fixtures"))]
    pub fn set_fixture_limits(&mut self, limits: CellLimits) {
        self.binding.limits = limits;
        self.clocks = Arc::default();
    }

    /// Head writes always use the client bound to this installation register.
    pub fn heads(&self) -> &HeadActs { &self.view.heads }

    /// Head reads share the writer's database-specific restore view.
    pub fn head_reads(&self) -> &Arc<dyn HeadReads> { &self.view.head_reads }

    /// Segment reads select the same view as head reads.
    pub fn segments(&self) -> &Arc<dyn SegmentReads> { &self.view.segments }

    /// The client's head registers. Only unregistered fixtures have none.
    pub fn scoped_heads(&self) -> Option<&Arc<ScopedHeadRegisters>> { self.view.registers.scoped() }

    pub fn monotonic(&self) -> &Arc<dyn logkeeper_effects::Monotonic> { &self.monotonic }

    /// `scope`'s pool, through `log`, the pool's handle, for a test. It owns its node's served log alone: see [`Self::over`].
    #[cfg(any(test, feature = "test-fixtures"))]
    pub fn new(log: Arc<logkeeper::Log>, verifier: Arc<dyn EvidenceVerifier>, limits: CellLimits, scope: Scope) -> Self {
        let keys = Arc::clone(log.segment_keys());
        let mut pool = Self::over(log.monotonic().clone(), log.clone(), keys, verifier, limits, scope);
        pool.view.native = Some(log);
        pool
    }

    /// Assembles separately supplied log roles with the key home that serves their segments, for a test.
    ///
    /// The served log is one database of the node, and its claim keeper is its only writer. This makes a keeper of its own, so
    /// of two pool logs of one node the later one fences the earlier, whose next landed write is answered as unknown. Give
    /// the second one the keeper of the first ([`Self::with_claims`]). A process has one keeper ([`Self::for_node`]).
    #[cfg(any(test, feature = "test-fixtures"))]
    pub fn over<L>(
        monotonic: Arc<dyn logkeeper_effects::Monotonic>,
        log: Arc<L>, segment_keys: Arc<dyn SegmentKeys>, verifier: Arc<dyn EvidenceVerifier>, limits: CellLimits, scope: Scope,
    ) -> Self
    where
        L: logkeeper_contract::LogNode + Heads + HeadReads + SegmentReads + Maintenance + Clock + 'static,
    {
        let served = crate::served::node_served_log(scope.cell.clone(), scope.pool.clone(), log.log_node());
        let claims = ClaimKeeper::Own(Arc::new(rtdb_served::served::Revocations::<crate::served::LogDomain>::over(
            Arc::clone(&log) as Arc<dyn Heads>, Arc::clone(&log) as Arc<dyn HeadReads>, served, Arc::clone(&verifier),
            Arc::clone(&monotonic), limits.clock_bounds,
        )));
        Self::assemble(monotonic, log, segment_keys, verifier, limits, scope, claims, HeadAuthority::UnregisteredFixture, Arc::default())
    }

    /// This pool log with the claim keeper that the node's other pool logs of a test have.
    #[cfg(any(test, feature = "test-fixtures"))]
    pub fn with_claims(mut self, claims: ClaimKeeper) -> Self {
        self.claims = claims;
        self
    }

    /// One tier supplies both the node's client and the register that tracks its installations.
    /// The host shares its claim keeper across all routed pools in the same cell and domain.
    pub fn for_node(
        tier: &crate::keeper::LogTier, limits: CellLimits, scope: Scope,
        claims: ClaimKeeper,
    ) -> std::io::Result<Self> {
        if !boundary_step::node_clock(limits.quiet() == tier.quiet(), limits.clock_bounds.is_valid()) {
            return Err(std::io::Error::new(std::io::ErrorKind::InvalidInput, "invalid clock bounds or mismatched keeper silence"));
        }
        let log = tier.log()?;
        let registers = tier.scoped_heads();
        let served = registers.served_database(&log, log.node())
            .map_err(|_| std::io::Error::other("head register is not bound to the node's log"))?;
        if !boundary_step::node_scope(served.cell == scope.cell, served.pool.domain == scope.pool.domain) {
            return Err(std::io::Error::new(std::io::ErrorKind::InvalidInput, "pool outside the node's cell or domain"));
        }
        let mut pool = Self::assemble(
            log.monotonic().clone(), log.clone(), log.segment_keys().clone(), log.shared_evidence_verifier(), limits, scope, claims,
            HeadAuthority::Scoped(registers), Arc::clone(&tier.clocks),
        );
        pool.view.native = Some(log);
        pool.own_keepers = tier.keeper_inspection(&pool.scope)
            .map(|inspection| OwnKeepers::new(pool.scope.clone(), inspection));
        Ok(pool)
    }

    #[allow(clippy::too_many_arguments)]
    fn assemble<L>(
        monotonic: Arc<dyn logkeeper_effects::Monotonic>,
        log: Arc<L>, segment_keys: Arc<dyn SegmentKeys>, verifier: Arc<dyn EvidenceVerifier>, limits: CellLimits, scope: Scope,
        claims: ClaimKeeper, registers: HeadAuthority, clocks: Arc<PoolClocks>,
    ) -> Self
    where
        L: Heads + HeadReads + SegmentReads + Maintenance + Clock + 'static,
    {
        debug_assert!(limits.clock_bounds.is_valid(), "invalid X-7 ClockBounds on CellLimits");
        clocks.of(&scope.pool, limits.clock_bounds);
        let heads = HeadActs::new(Arc::clone(&log) as Arc<dyn Heads>);
        let heads = match &registers {
            HeadAuthority::Scoped(bound) => heads.scoped(Arc::clone(bound)),
            #[cfg(any(test, feature = "test-fixtures"))]
            HeadAuthority::UnregisteredFixture => heads,
        };
        Self {
            view: LogView {
                heads,
                head_reads: log.clone(),
                segments: log.clone(),
                maintenance: log.clone(),
                native: None,
                registers,
                restore: None,
            },
            segment_keys,
            monotonic,
            binding: PoolLogBinding {
                clock: log as Arc<dyn Clock>,
                verifier,
                limits,
                scope,
            },
            append_capacity: None,
            recovery: None,
            own_keepers: None,
            cell_write_fence: None,
            clocks,
            wall_gap: None,
            claims,
        }
    }

    /// Immutable configured X-7 clock uncertainty policy floor on this pool: its limits' bounds, the one copy (lane 14,
    /// wave-4 census D3).
    pub fn configured_clock_bounds(&self) -> ClockBounds {
        self.limits.clock_bounds
    }

    /// Monotone required per-answer skew policy floor on this pool (`>= configured_clock_bounds()`).
    /// Never polluted by observing a single keeper's wider signed bounds during a mixed-fleet change.
    pub fn policy_floor(&self) -> ClockBounds {
        self.clock_envelope().floor
    }

    /// The pool's clock envelope as it stands now.
    fn clock_envelope(&self) -> ClockEnvelope {
        self.clocks.of(&self.scope.pool, self.limits.clock_bounds)
    }

    /// Monotonically widens the required per-answer skew policy floor on this pool
    /// and returns the resulting active policy floor.
    pub fn widen_policy_floor(&self, required: ClockBounds) -> ClockBounds {
        self.clocks.update(&self.scope.pool, self.limits.clock_bounds, |current| { current.widen(required); }).floor
    }

    /// Fleet/provenance X-7 envelope (`policy_floor ∪ observed_clock_bounds`) used for
    /// lease waits, rate inflation, and restorable-floor margins.
    pub fn fleet_clock_bounds(&self) -> ClockBounds {
        self.clock_envelope().fleet_bounds()
    }

    /// Alias of [`Self::fleet_clock_bounds`].
    pub fn clock_bounds(&self) -> ClockBounds {
        self.fleet_clock_bounds()
    }

    #[cfg(any(test, feature = "test-fixtures"))]
    pub fn with_scoped_heads(mut self, scoped_heads: Arc<ScopedHeadRegisters>) -> Self {
        self.view.heads = self.view.heads.scoped(Arc::clone(&scoped_heads));
        self.view.registers = HeadAuthority::Scoped(scoped_heads);
        self
    }

    pub fn with_recovery_history(mut self, shipper: SegmentShipper) -> Self {
        self.recovery = Some(shipper);
        self
    }

    pub fn with_cell_write_fence(mut self, fence: Arc<dyn CellWriteFence>) -> Self {
        self.cell_write_fence = Some(fence);
        self
    }

    /// Whether this node may answer a read of the pool's databases ([`require_region`]).
    pub fn require_region(&self) -> Result<RegionServed> { require_region(self.cell_write_fence.as_deref()) }

    pub fn with_wall_gap(mut self, gap: Arc<crate::wall_gap::WallGap>) -> Self {
        self.wall_gap = Some(gap);
        self
    }

    pub fn wall_gap(&self) -> Option<&Arc<crate::wall_gap::WallGap>> { self.wall_gap.as_ref() }

    pub fn with_append_capacity(mut self, capacity: Arc<AppendCapacity>) -> Self {
        self.append_capacity = Some(capacity);
        self
    }

    pub fn append_capacity(&self) -> Option<&Arc<AppendCapacity>> { self.append_capacity.as_ref() }

    /// Who keeps what this process serves from the pool's unended tails ([`crate::served`]).
    pub fn claims(&self) -> &ClaimKeeper { &self.claims }

    /// The witness of `db`'s declared loss, from its checked head: `None` unless its `End` names a successor. Only a head
    /// that was read says that a database is not lost. A register that holds no head refuses.
    pub async fn lost_end(&self, db: Uuid) -> Result<Option<crate::lost_end::LostEnd>> {
        match self.read_loss(db).await? {
            LossRead::Lost(lost) => Ok(Some(lost)),
            LossRead::NotLost => Ok(None),
            LossRead::NoHead => Err(crate::no_head()),
        }
    }

    async fn read_loss(&self, db: Uuid) -> Result<LossRead> {
        let log = self.database(db);
        let head = match log.head().await {
            Ok(head) => head,
            Err(Refusal::NotFound) => return Ok(LossRead::NoHead),
            Err(error) => return Err(crate::log_error(error)),
        };
        crate::checked_head(&log, &head.value)?;
        let lost = match crate::lost_end::LostEnd::checked(db, &head) {
            Ok(lost) => lost,
            Err(error) if error.code == crate::errors::MULTI_NOT_LOST => return Ok(LossRead::NotLost),
            Err(damaged) => return Err(damaged),
        };
        log.require_end_envelope(&head).await.map_err(crate::log_error)?;
        Ok(LossRead::Lost(log.surviving(&head, lost).await?))
    }

    /// The declared losses that lead from `db` to the database that continues its history, or `None` when `db` did not end
    /// in one that names a successor. A successor can be lost in its turn. The chain ends at a successor with no head here:
    /// no loss of it is declared here, and whoever opens it finds it missing.
    pub async fn loss_chain(&self, db: Uuid) -> Result<Option<crate::lost_end::LossChain>> {
        let Some(first) = self.lost_end(db).await? else { return Ok(None) };
        let mut chain = crate::lost_end::LossChain::begin(first)?;
        while let LossRead::Lost(next) = self.read_loss(chain.successor()).await? {
            chain = chain.followed_by(next)?;
        }
        Ok(Some(chain))
    }

    /// Re-offer a known database to the native keeper worker. Separately supplied
    /// roles have no native queue. Admission never certifies a retirement.
    pub fn wake_retirements(&self, database: Uuid) -> Result<()> {
        if let Some(log) = &self.view.native {
            log.wake_retirements(&log_address::log_ref(&self.scope.db(database))).map_err(crate::log_error)?;
        }
        Ok(())
    }

    /// Route reads within the domain without transferring the node's local keeper or append authority.
    pub fn routed_to(mut self, pool: PoolId) -> ReadResult<Self> {
        match database_scope_w31_step::rerouted(self.scope.pool.domain == pool.domain, self.scope.pool == pool) {
            Reroute::Refused => return Err(Refusal::NotInScope),
            Reroute::Kept => {}
            Reroute::Moved => {
                self.own_keepers = None;
                self.append_capacity = None;
                self.binding.scope.pool = pool;
            }
        }
        Ok(self)
    }

    /// Only the two route-free logs of this handle's own bound node, never a peer's or a restore client's.
    pub fn node_log_databases(&self) -> Option<[Uuid; 2]> {
        let client = self.view.native.as_ref()?;
        let logs = self.scoped_heads()?.bound_node_logs(client, client.node()).ok()?;
        let serves = self.own_keepers.as_ref()?.serves(&self.scope.cell, &self.scope.pool);
        let here = log_address::group_ref(&self.scope);
        let elsewhere = logs.iter().any(|log| boundary_step::foreign_route(here.cluster == log.cluster, here.owner == log.owner));
        database_scope_w31_step::tells_node_logs(serves, elsewhere).then(|| logs.map(|log| log_address::database_id(log.log)))
    }

    /// The log of the pool's database `db`: where a database's address is built.
    pub fn database(&self, db: Uuid) -> DatabaseLog {
        DatabaseLog {
            view: self.view.clone(),
            segment_keys: Arc::clone(&self.segment_keys),
            monotonic: Arc::clone(&self.monotonic),
            binding: DatabaseLogBinding {
                clock: Arc::clone(&self.clock),
                verifier: Arc::clone(&self.verifier),
                limits: self.limits,
                db: self.scope.db(db),
            },
            append_capacity: self.append_capacity.clone(),
            recovery: self.recovery.clone(),
            own_keepers: self.own_keepers.as_ref().filter(|owner| owner.serves(&self.scope.cell, &self.scope.pool)).cloned(),
            cell_write_fence: self.cell_write_fence.clone(),
            clocks: Arc::clone(&self.clocks),
            wall_gap: self.wall_gap.clone(),
            claims: self.claims.clone(),
        }
    }
}

/// Immutable view of the authority and address bound by [`DatabaseLog`].
/// Only the log owns the binding. Field reads borrow it through shared dereference.
#[derive(Clone)]
#[non_exhaustive]
pub struct DatabaseLogBinding {
    pub clock: Arc<dyn Clock>,
    pub verifier: Arc<dyn EvidenceVerifier>,
    /// The cell's limits written under.
    pub limits: CellLimits,
    /// Routing address. Use [`DatabaseLog::routed_to`] to change pools. Keeper authority is bound independently.
    pub db: DbRef,
}

impl std::ops::Deref for DatabaseLog {
    type Target = DatabaseLogBinding;
    fn deref(&self) -> &Self::Target { &self.binding }
}

/// One database's log: the roles of the pool's log handle, the verifier every head read through it is checked
/// under, and the cell's limits it is written under ([`PoolLog::database`]).
///
/// ```compile_fail,E0616
/// fn bypass(log: &rtdb_log::DatabaseLog) {
///     let _ = &log.view.maintenance;
/// }
/// ```
///
/// ```compile_fail,E0616
/// fn replace(log: &mut rtdb_log::DatabaseLog, other: &rtdb_log::DatabaseLog) {
///     log.view = other.view.clone();
/// }
/// ```
///
/// ```compile_fail,E0616
/// fn replace_writer(log: &mut rtdb_log::DatabaseLog, other: &rtdb_log::DatabaseLog) {
///     log.view.heads = other.view.heads.clone();
/// }
/// ```
///
/// ```compile_fail,E0594
/// fn replace_limits(log: &mut rtdb_log::DatabaseLog, other: &rtdb_log::DatabaseLog) {
///     log.limits = other.limits.clone();
/// }
/// ```
///
/// ```compile_fail,E0594
/// fn replace_clock(log: &mut rtdb_log::DatabaseLog, other: &rtdb_log::DatabaseLog) {
///     log.clock = other.clock.clone();
/// }
/// ```
///
/// ```compile_fail,E0594
/// fn replace_verifier(log: &mut rtdb_log::DatabaseLog, other: &rtdb_log::DatabaseLog) {
///     log.verifier = other.verifier.clone();
/// }
/// ```
///
/// ```compile_fail,E0594
/// fn replace_db(log: &mut rtdb_log::DatabaseLog, other: &rtdb_log::DatabaseLog) {
///     log.db = other.db.clone();
/// }
/// ```
#[derive(Clone)]
pub struct DatabaseLog {
    view: LogView,
    pub(crate) segment_keys: Arc<dyn SegmentKeys>,
    pub(crate) monotonic: Arc<dyn logkeeper_effects::Monotonic>,
    binding: DatabaseLogBinding,
    append_capacity: Option<Arc<AppendCapacity>>,
    recovery: Option<SegmentShipper>,
    /// Bound to the node's original cell and pool. Rechecked against the current address.
    own_keepers: Option<OwnKeepers>,
    cell_write_fence: Option<Arc<dyn CellWriteFence>>,
    /// Every route on this tier looks up its own pool in the same X-7 registry.
    clocks: Arc<PoolClocks>,
    /// Measures this host's wall clock at each round. Only a serving node sets it.
    pub(crate) wall_gap: Option<Arc<crate::wall_gap::WallGap>>,
    claims: ClaimKeeper,
}

/// A restore fence keeps the segment and its verified quorum end together.
/// The restoring turn and register come from the same database handle.
pub struct RestoreFence<'a> {
    owner: Option<(&'a ScopedHeadRegisters, &'a RestoreTurn)>,
    segment: &'a SegmentRef,
    end: Lsn,
    chain: Digest32,
    certificate: FenceCertificate,
}

impl RestoreFence<'_> {
    /// The quorum's signed replies that gave this end.
    pub fn certificate(&self) -> &FenceCertificate { &self.certificate }

    pub fn recovered(&self) -> (Lsn, Digest32) { (self.end, self.chain) }

    pub fn is_empty(&self) -> bool {
        crate::scoped_head::empty_restore(self.segment.genesis.base.0, self.end.0)
    }

    /// Whether the restore record is in the segment for good, or never will be. A segment with more than one position
    /// is not a restore's.
    pub fn settled(&self) -> Result<crate::scoped_head::RestoreEnd> {
        crate::scoped_head::settled_restore(self.segment.genesis.base.0, self.end.0)
            .ok_or_else(|| crate::log_anomaly(Refusal::Corrupted))
    }

    /// The segment whose fence supplied this end and chain.
    pub fn segment(&self) -> &SegmentRef { self.segment }

    /// Roll back only a refused, still-empty private attempt. A later
    /// working segment may already occupy the same position.
    pub async fn cancel_empty(&self) -> ReadResult<()> {
        if !self.is_empty() { return Err(Refusal::Corrupted); }
        if let Some((registers, turn)) = self.owner {
            registers.cancel_fenced_empty_restore(turn, self).await?;
        }
        Ok(())
    }
}

/// A pending restore that is decided: a quorum fence of its segment holds its record, its private head is already parked over
/// that record, or the caller read its decision in the bucket. What is left is to expose it or to finish giving it up, and
/// nobody is asked again whether it may happen. Only [`DatabaseLog::end_unrecorded_restore`] makes one.
#[must_use = "a committed restore keeps the head from every reader until it is exposed"]
pub struct CommittedRestore<'a> {
    pub retry: [u8; 32],
    pub predecessor_epoch: u64,
    pub base: Versioned<Head>,
    pub working: Versioned<Head>,
    pub claim: RestoreClaim<'a>,
    decided: Decided,
}

/// The restore above is decided. Only [`DatabaseLog::end_unrecorded_restore`] makes one.
pub(crate) struct Decided(());

/// Why an erase cannot fence the restore that hides its head. The erase stays owed and asks again, and an operator reads
/// here what it waits for.
fn erase_fence_refused(error: WriteError) -> Anomaly {
    let unanswered = matches!(&error, WriteError::Unknown(unknown) if matches!(unknown.cause, UnknownCause::Keepers));
    let refused = crate::write_error(error);
    if !unanswered { return refused; }
    refused.with_context("cause", "a pending restore hides the head, and its own keepers do not answer".into())
}

impl CommittedRestore<'_> {
    /// Returns the head to its parked base. Only a restore whose key already records that it was given up may end so: a
    /// declared loss stopped between that record and the release. A writer of the restore that still runs can store no receipt
    /// over that record, so nothing that it still appends is ever shown, and no keeper is asked.
    pub async fn finish_giving_up(self) -> Result<()> { self.claim.give_up(GivenUp::by_decision(self.decided)).await.map_err(crate::log_anomaly) }
}

/// What a declared loss finds of the restore that hides a database's head.
pub enum HiddenRestore<'a> {
    /// No restore is pending, it reserved no segment, its private head is parked, or a quorum of its keepers answers.
    /// [`DatabaseLog::end_unrecorded_restore`] settles each of them without an operator's word.
    Settles,
    /// The evidence does not account for every member of the restore's segment, or a member it names still answers.
    Unproven { refusal: Refusal, segment: SegmentRef },
    /// The segment is lost under the evidence.
    Lost(LostRestore<'a>),
}

/// A pending restore whose own segment lost its keepers. The segment holds at most the restore's one record. The parked
/// base below it is complete in the bucket, so giving the restore up loses no commit of the database.
#[must_use = "the restore still hides the head until it is given up"]
pub struct LostRestore<'a> {
    pub retry: [u8; 32],
    pub base: Versioned<Head>,
    pub segment: SegmentRef,
    claim: RestoreClaim<'a>,
    given_up: GivenUp,
}

impl LostRestore<'_> {
    /// Returns the head to the parked base. The restore cannot seal or be exposed any more. Its key must already record that
    /// it was given up, because its writer may still run and would store its receipt otherwise.
    pub async fn release(self) -> Result<()> { self.claim.give_up(self.given_up).await.map_err(crate::log_anomaly) }
}

/// A parked database whose head a restore hides, and the log that can end it there. The End leaves no mark and no restore, so
/// it needs no word of the restore's keepers. Nobody was told that a restore under a mark is done, and the End is written
/// only over the mark that was read here, so it loses no answered commit.
///
/// The caller judges the Drop over `base` and seals it through `log` at the base's version and its recorded end
/// ([`DatabaseLog::seal_terminal_at`]). A restore that moved, finished or was given up since then refuses the seal as Busy
/// or with the head that stands. After a lost reply the same log shows the End, and its selected control tells whose it is.
///
/// The restore's own segment gets no other record: its members are in the installed record since before the head named it,
/// and the disposal of an ended log hands those over and destroys every key of the database that is still listed.
#[must_use = "a restore still hides the head"]
pub struct HiddenBase {
    pub retry: [u8; 32],
    /// The parked head as it was before the restore, with its writer epoch, last seal and standing. All of it was read from
    /// the object that the End replaces.
    pub base: HeadObservation,
    /// The restore's own head, read from the same object.
    pub working: Versioned<Head>,
    /// Reads the base while the mark stands, and seals nothing but a terminal End.
    pub log: DatabaseLog,
}

/// A keeper that heard the segment's writer within the quiet window refuses the fence. That writer still restores.
fn restore_fence_refused(error: WriteError) -> Anomaly {
    match error {
        WriteError::Definite(Refusal::NotSilent { .. }) => crate::log_anomaly(Refusal::Busy),
        error => crate::write_anomaly(error),
    }
}

impl DatabaseLog {
    #[cfg(any(test, feature = "test-fixtures"))]
    pub fn set_fixture_limits(&mut self, limits: CellLimits) {
        self.binding.limits = limits;
        self.clocks = Arc::default();
    }

    #[cfg(any(test, feature = "test-fixtures"))]
    pub fn set_fixture_clock(&mut self, clock: Arc<dyn Clock>) {
        self.binding.clock = clock;
    }

    #[cfg(test)]
    pub(crate) fn set_fixture_verifier(&mut self, verifier: Arc<dyn EvidenceVerifier>) {
        self.binding.verifier = verifier;
    }

    /// Head writes always use the client bound to this installation register.
    pub fn heads(&self) -> &HeadActs { &self.view.heads }

    /// Head reads share the writer's database-specific restore view.
    pub fn head_reads(&self) -> &Arc<dyn HeadReads> { &self.view.head_reads }

    /// Segment reads select the same view as head reads.
    pub fn segments(&self) -> &Arc<dyn SegmentReads> { &self.view.segments }

    /// The client's head registers. Only unregistered fixtures have none.
    pub fn scoped_heads(&self) -> Option<&Arc<ScopedHeadRegisters>> { self.view.registers.scoped() }

    pub fn monotonic(&self) -> &Arc<dyn logkeeper_effects::Monotonic> { &self.monotonic }

    /// A fence is scoped to the database. A move can leave its segment in a different pool of the same domain.
    pub async fn fence(&self, segment: &SegmentRef) -> WriteResult<FenceCertificate> {
        self.admit_fence(segment)?;
        self.view.maintenance.fence(segment).await
    }

    /// [`Self::fence`] with the signatures of a quorum that itself holds the end. A certificate that is stored as the only
    /// evidence of a park needs them, because it must still stand once every keeper is gone.
    pub async fn fence_requiring_holders(&self, segment: &SegmentRef) -> WriteResult<FenceCertificate> {
        self.admit_fence(segment)?;
        self.view.maintenance.fence_requiring_holders(segment, self.verifier.now()).await
    }

    fn admit_fence(&self, segment: &SegmentRef) -> ReadResult<()> {
        match database_scope_w31_step::fence_request(self.owns(segment), segment.consistent()) {
            FenceRequest::Elsewhere => Err(Refusal::NotInScope),
            FenceRequest::Corrupt => Err(Refusal::Corrupted),
            FenceRequest::Ask => Ok(()),
        }
    }

    /// Inject failures without exposing the underlying maintenance port.
    #[cfg(any(test, feature = "test-fixtures"))]
    pub fn set_fixture_maintenance(&mut self, port: Arc<dyn Maintenance>) {
        self.view.maintenance = port;
    }

    #[cfg(any(test, feature = "test-fixtures"))]
    pub fn set_fixture_head_reads(&mut self, port: Arc<dyn HeadReads>) {
        self.view.head_reads = port;
    }

    #[cfg(any(test, feature = "test-fixtures"))]
    pub fn set_fixture_segments(&mut self, port: Arc<dyn SegmentReads>) {
        self.view.segments = port;
    }

    /// Simulate an external retirement outside the RTDB journal in recovery tests.
    #[cfg(any(test, feature = "test-fixtures"))]
    pub async fn drop_segment_fixture(&self, segment: &SegmentRef, coverage: &NamedCheckpoint) -> WriteResult<()> {
        self.view.maintenance.drop_segment(segment, coverage).await
    }

    /// One read-only quorum-fence round of `segment`, a segment of this database (Logkeeper QUORUM-FENCE-CERT). It
    /// fences, repairs and writes nothing. `Certified` only when the round's certificate verifies again here, against
    /// `segment` under this log's verifier and the segment's own writer binding; Logkeeper's `Unknown` stays
    /// [`QuorumFenced::Unknown`]. Verified fenced positions that contradict each other are Logkeeper's `Corrupted`,
    /// and a certificate that does not verify here is refused as its check refuses it.
    pub async fn quorum_fence(&self, segment: &SegmentRef) -> ReadResult<QuorumFenced> {
        Ok(match self.checked_quorum_fence(segment).await? {
            Some((_, end, chain)) => QuorumFenced::Certified { segment: segment.id, end, chain },
            None => QuorumFenced::Unknown,
        })
    }

    async fn checked_quorum_fence(&self, segment: &SegmentRef) -> ReadResult<Option<(FenceCertificate, Lsn, Digest32)>> {
        if !self.owns(segment) || !segment.genesis.verify_kept_writer_binding(self.verifier.as_ref()) {
            return Err(Refusal::Corrupted);
        }
        match self.segments().quorum_fence(segment).await? {
            QuorumFenceOutcome::Certified(fence) => {
                let (end, chain) = fence.verify(segment, self.verifier.now())?;
                Ok(Some((fence.certificate, end, chain)))
            }
            QuorumFenceOutcome::Unknown { .. } => Ok(None),
        }
    }

    /// The version line that the first frame of `genesis`'s segment states, `None` when the segment holds none that reads.
    pub async fn first_frame_line(&self, genesis: &SegmentGenesis) -> Result<Option<rtdb_frame_evidence::frame_header::FrameCoordinates>> {
        let segment = SegmentRef::new(genesis.clone());
        let page = match self.segments().read(&segment, genesis.base, 1).await {
            Ok(page) if boundary_step::first_page(page.from.0, genesis.base.0, page.records.len()) => page,
            Ok(_) | Err(Refusal::NotFound | Refusal::Punctured | Refusal::Lapsed) => return Ok(None),
            Err(error) => return Err(crate::log_error(error)),
        };
        let frame = crate::segment_log::commitment::verify_opening(&segment, &page, genesis.base, self.verifier.now().replication())?;
        let version = self.facts().home_version(&frame)?;
        rtdb_frame_evidence::frame_header::FrameCoordinates::aligned_at(genesis.base, version).map(Some)
    }

    pub fn facts(&self) -> &'static dyn rtdb_frame_evidence::frame_facts::FrameFacts {
        self.scoped_heads().map_or(&rtdb_frame_evidence::frame_facts::AlignedFacts, |registers| registers.facts)
    }

    pub fn append_capacity(&self) -> Option<&Arc<AppendCapacity>> { self.append_capacity.as_ref() }

    pub fn cell_write_fence(&self) -> Option<&Arc<dyn CellWriteFence>> { self.cell_write_fence.as_ref() }

    /// Whether this node may answer a read of the database opened at `register` ([`require_region`]). One opened at no
    /// head register is in no cell, so no region can have replaced it.
    pub fn require_region(register: Option<&Self>) -> Result<RegionServed> {
        require_region(register.and_then(|register| register.cell_write_fence.as_deref()))
    }

    /// What a loss of the region would leave of the database ([`CellWriteFence::coverage`]).
    pub fn region_coverage(&self) -> Option<RegionCoverage> {
        self.cell_write_fence.as_ref().and_then(|fence| fence.coverage(self.database()))
    }

    /// `ceiling` tightened to the instant the cell's write fence allows an append until.
    pub fn bounded_append(&self, ceiling: Option<i64>) -> Option<i64> {
        let allowed = self.cell_write_fence.as_ref().and_then(|fence| fence.append_ceiling());
        tighter_limit(ceiling, allowed)
    }

    pub async fn check_cell_writer(&self) -> ReadResult<()> {
        if let Some(fence) = &self.cell_write_fence {
            fence.check(&self.db.cell).await?;
        }
        Ok(())
    }

    /// `db` of `scope`'s pool, through `log`, the pool's handle, for a test ([`PoolLog::over`]).
    #[cfg(any(test, feature = "test-fixtures"))]
    pub fn open(log: Arc<logkeeper::Log>, verifier: Arc<dyn EvidenceVerifier>, limits: CellLimits, scope: &Scope, db: Uuid) -> Self {
        PoolLog::new(log, verifier, limits, scope.clone()).database(db)
    }

    #[cfg(any(test, feature = "test-fixtures"))]
    pub fn over<L>(
        monotonic: Arc<dyn logkeeper_effects::Monotonic>,
        log: Arc<L>, segment_keys: Arc<dyn SegmentKeys>, verifier: Arc<dyn EvidenceVerifier>, limits: CellLimits, scope: &Scope, db: Uuid,
    ) -> Self
    where
        L: logkeeper_contract::LogNode + Heads + HeadReads + SegmentReads + Maintenance + Clock + 'static,
    {
        PoolLog::over(monotonic, log, segment_keys, verifier, limits, scope.clone()).database(db)
    }

    /// Preserve the database and view, with the same authority restrictions as pool routing.
    pub fn routed_to(self, pool: PoolId) -> ReadResult<Self> {
        Ok(self.pool().routed_to(pool)?.database(self.database()))
    }

    /// The pool this database lives in, through the same handle.
    pub fn pool(&self) -> PoolLog {
        PoolLog {
            view: self.view.clone(),
            segment_keys: Arc::clone(&self.segment_keys),
            monotonic: Arc::clone(&self.monotonic),
            binding: PoolLogBinding {
                clock: Arc::clone(&self.clock),
                verifier: Arc::clone(&self.verifier),
                limits: self.limits,
                scope: self.scope(),
            },
            append_capacity: self.append_capacity.clone(),
            recovery: self.recovery.clone(),
            own_keepers: self.local_keepers().cloned(),
            cell_write_fence: self.cell_write_fence.clone(),
            clocks: Arc::clone(&self.clocks),
            wall_gap: self.wall_gap.clone(),
            claims: self.claims.clone(),
        }
    }

    /// Immutable configured X-7 clock uncertainty policy floor on this handle: its limits' bounds, the one copy.
    pub fn configured_clock_bounds(&self) -> ClockBounds {
        self.limits.clock_bounds
    }

    /// Monotone required per-answer skew policy floor on this handle (`>= configured_clock_bounds()`).
    /// Never polluted by observing a single keeper's wider signed bounds during a mixed-fleet change.
    pub fn policy_floor(&self) -> ClockBounds {
        self.clock_envelope().floor
    }

    /// The pool's clock envelope as it stands now.
    fn clock_envelope(&self) -> ClockEnvelope {
        self.clocks.of(&self.db.pool, self.limits.clock_bounds)
    }

    /// Monotonically widens the required per-answer skew policy floor on this handle
    /// and returns the resulting active policy floor.
    pub fn widen_policy_floor(&self, required: ClockBounds) -> ClockBounds {
        self.clocks.update(&self.db.pool, self.limits.clock_bounds, |current| { current.widen(required); }).floor
    }

    /// Fleet/provenance X-7 envelope (`policy_floor ∪ observed_clock_bounds`) used for
    /// lease waits, rate inflation, and restorable-floor margins.
    pub fn fleet_clock_bounds(&self) -> ClockBounds {
        self.clock_envelope().fleet_bounds()
    }

    /// Alias of [`Self::fleet_clock_bounds`].
    pub fn clock_bounds(&self) -> ClockBounds {
        self.fleet_clock_bounds()
    }

    /// Authenticated X-7 clock uncertainty bounds observed from verified keeper
    /// witness/stamp rounds (joined with the active policy floor), or `None` before
    /// any authenticated keeper reading has been observed on this pool handle.
    pub fn authenticated_clock_bounds(&self) -> Option<ClockBounds> {
        self.clock_envelope().authenticated()
    }

    /// Records authenticated keeper-signed `ClockBounds` observed from a verified
    /// witness or stamp round, widening the shared pool fleet envelope monotonically
    /// (`policy_floor ∪ observed`) without mutating [`Self::policy_floor`].
    pub fn observe_clock_bounds(&self, observed: ClockBounds) -> ClockBounds {
        self.clocks.update(&self.db.pool, self.limits.clock_bounds, |current| { current.observe(observed); }).fleet_bounds()
    }

    pub(crate) fn wall_rate(&self) -> u32 {
        self.clocks.wall_rate(self.limits.clock_bounds)
    }

    /// Another database of the same pool, through the same handle: a fork child, or a declared loss's successor.
    pub fn sibling(&self, db: Uuid) -> Self {
        self.pool().database(db)
    }

    pub fn database(&self) -> Uuid { self.db.db }

    /// Where Logkeeper finds this database's log.
    pub fn log_ref(&self) -> LogRef { log_address::log_ref(&self.db) }

    /// Whether `head` of this database lies in the pool that this log is routed to.
    pub fn holds_pool(&self, head: &Versioned<Head>) -> bool {
        let local = log_address::group_id(&self.db.pool);
        database_scope_w31_step::holds_group(head.owner.scope == local.scope, head.owner.group == local.group)
    }

    /// Whether `segment` is one of this database, in whatever pool.
    fn owns(&self, segment: &SegmentRef) -> bool { segment.log_ref().same_log(&self.log_ref()) }

    /// Who keeps what this process serves from the pool's unended tails ([`crate::served`]), shared with the pool.
    pub fn claims(&self) -> &ClaimKeeper { &self.claims }

    pub fn recovery_shipper(&self) -> Option<&SegmentShipper> {
        self.recovery.as_ref()
    }

    /// The permission to reclaim below `checkpoint`: its evidence verifies, `root` proves that its root is stored, and the
    /// public head of its database names its cut. A restore's private view names nothing, since its turn can be cancelled.
    pub async fn name_checkpoint(&self, checkpoint: &Checkpoint, root: &ProvenRoot) -> ReadResult<NamedCheckpoint> {
        self.name_checkpoint_past(checkpoint, root, &[]).await
    }

    pub(crate) async fn name_checkpoint_past(
        &self, checkpoint: &Checkpoint, root: &ProvenRoot, unheld: &dyn logkeeper_contract::UnheldSource,
    ) -> ReadResult<NamedCheckpoint> {
        self.require_public_head()?;
        if !root.proves(checkpoint) { return Err(Refusal::InvalidBasis); }
        NamedCheckpoint::confirm_past(
            checkpoint.clone(), unheld, self.head_reads().as_ref(), self.segments().as_ref(), self.verifier.as_ref(),
        ).await
    }

    /// Destroys the key of `segment`, whose records end at `end`, all below `basis`. Logkeeper finds the segment's end itself
    /// before it sends the delete, and refuses one past the same checkpoint, so a wrong `end` lets nothing more go.
    pub async fn drop_covered_segment(
        &self, segment: &SegmentRef, end: Lsn, basis: &crate::TrimBasis, unheld: &dyn logkeeper_contract::UnheldSource,
        receipt: &crate::KeeperJournaled<SegmentKeepers>,
    ) -> WriteResult<RegionalSegmentDrop> {
        self.require_public_head()?;
        if !segment.consistent() || !self.owns(segment) || !basis.covers(segment.log_ref(), end)
            || !receipt.roster().names_the_same(&SegmentKeepers::of(segment)?)
        {
            return Err(Refusal::InvalidBasis.into());
        }
        self.view.maintenance.drop_segment_past(segment, basis.named(), unheld).await?;
        Ok(self.regional_segment_drop(segment.id))
    }

    fn retirement_inventory<'a>(&'a self, scope: &'a ScopeId) -> Result<Option<Box<dyn RetirementInventory + 'a>>> {
        self.segment_keys.retirement_inventory(scope).map_err(retirement_error)
    }

    async fn follow_retirement(&self, segment: SegmentId) -> Result<key_step::Port> {
        let followed = self.segment_keys.follow_retirement(&log_address::scope_id(&self.db.pool.domain), log_address::log_id(self.db.db), segment)
            .await.map_err(retirement_error)?;
        Ok(if followed { key_step::Port::Retired } else { key_step::Port::Pending })
    }

    /// Follow only an existing primary marker. Neither a failed follow nor a
    /// failed independent observation settles the debt.
    pub async fn reconcile_segment_drop(&self, segment: SegmentId) -> Result<Option<RegionalSegmentDrop>> {
        let port = self.follow_retirement(segment).await?;
        if matches!(port, key_step::Port::Pending) { return Ok(None); }
        let key = self.segment_key_state(&self.db, segment).await;
        self.observed_drop(segment, key, port)
    }

    /// Read both regions without issuing a write or following a partial tombstone.
    pub async fn confirm_tombstoned_segment_drop(&self, segment: SegmentId) -> Result<Option<RegionalSegmentDrop>> {
        let key = self.segment_key_state(&self.db, segment).await;
        self.observed_drop(segment, key, key_step::Port::NotAsked)
    }

    fn observed_drop(&self, segment: SegmentId, key: SegmentKeyState, port: key_step::Port) -> Result<Option<RegionalSegmentDrop>> {
        match key_step::done(key.told(), port) {
            key_step::Done::Yes => Ok(Some(self.regional_segment_drop(segment))),
            key_step::Done::NotYet => Ok(None),
            key_step::Done::Unread => Err(crate::log_error(key.refusal().unwrap_or(Refusal::Unreachable))),
        }
    }

    fn regional_segment_drop(&self, segment: SegmentId) -> RegionalSegmentDrop {
        RegionalSegmentDrop { db: self.db.clone(), segment }
    }

    /// Retires one window after the exact segment's regional key acknowledgement.
    /// Only the final window returns the segment that can now settle.
    pub async fn retire_segment_recovery(
        &self, acknowledgement: RegionalSegmentDrop, base: Lsn, end: Lsn,
    ) -> Result<Option<SegmentId>> {
        if !acknowledgement.db.same_database(&self.db) {
            return Err(crate::log_error(Refusal::InvalidBasis));
        }
        let segment = acknowledgement.segment;
        if let Some(recovery) = &self.recovery
            && !recovery.retire(&self.log_ref(), segment, base, end).await?
        {
            return Ok(None);
        }
        Ok(Some(segment))
    }

    /// Deletes the exact key proved local by the checked ending and its predecessor walk.
    pub async fn drop_terminal_segment(
        &self, ended: &EndedLog, segment: &TerminalSegment, receipt: &crate::KeeperJournaled<SegmentKeepers>,
    ) -> Result<RegionalSegmentDrop> {
        let log = self.log_ref();
        if !ended.log_ref().same_log(&log) || !segment.log_ref().same_log(&log)
            || !receipt.roster().names_the_same(&segment.keepers().map_err(crate::log_error)?)
        {
            return Err(crate::log_error(Refusal::InvalidBasis));
        }
        let id = segment.id();
        // A lost acknowledgement can leave the journal pending after both
        // regions settled. Recover that receipt without sending a new delete.
        if let Some(ack) = self.confirm_tombstoned_segment_drop(id).await? {
            return Ok(ack);
        }
        self.delete_segment_key(&ended.dead_key(id)).await?;
        self.confirm_tombstoned_segment_drop(id).await?.ok_or_else(|| crate::log_error(Refusal::Busy))
    }

    /// Boundedly deletes segment keys of a checked [`EndedLog`] one lexicographic page at a time,
    /// starting strictly after `*attempted`, confirming two-region [`SegmentKeyState::Tombstoned`] for
    /// every retired key.
    ///
    /// A last page without a key covers every segment that a head ever installed. `ended` was read from the public head
    /// before the listing, so no head installs a segment after it, and an installed segment's key was stored in both
    /// regions before its head was written. This holds for a restore's private head too, which is part of the same object.
    /// A key that still lands after that page is of a segment that never opened, so it seals nothing. The sweep needs no
    /// wait for the object store (Logkeeper `admit_ended_keys`, Lean `ks_late_key_is_of_no_segment`).
    ///
    /// Fails closed (`reconciliation_complete: false`, `saw_work: true`) when no two-region
    /// reconciliation port is configured, so terminal finality can never rely on a single-region or
    /// live-only listing.
    async fn retire_terminal_segment_batch(
        &self, ended: &EndedLog, mut segments: Vec<SegmentId>, attempted: &mut Option<SegmentId>,
        budget: usize, page_next_after: Option<SegmentId>,
    ) -> Result<TerminalKeySweepPage> {
        segments.sort_unstable();
        segments.dedup();
        let mut retired = Vec::new();
        let truncated = boundary_step::more_segments(segments.len(), budget);
        for segment in segments.into_iter().take(budget) {
            *attempted = Some(segment);
            self.delete_segment_key(&ended.dead_key(segment)).await?;
            if self.segment_key_state(&self.db, segment).await.retired()? { retired.push(segment); }
        }
        let next_after = key_step::resumes_after(truncated, *attempted, page_next_after);
        Ok(TerminalKeySweepPage { retired, next_after, saw_work: true, reconciliation_complete: true })
    }

    pub async fn retire_remaining_keys_page(
        &self,
        inventory: &crate::JournaledEnd<EndedLog>,
        attempted: &mut Option<SegmentId>,
        page_limit: usize,
        max_deletes: usize,
    ) -> Result<TerminalKeySweepPage> {
        let ended = inventory.ended();
        let after = *attempted;
        let scope = log_address::scope_id(&self.db.pool.domain);
        let inventory = self.retirement_inventory(&scope)?;
        let port = match (crate::scope_step::terminal_sweep_gate(ended.log_ref().same_log(&self.log_ref()), inventory.is_some()), inventory) {
            (crate::scope_step::TerminalSweepGate::ForeignDb, _) => return Err(crate::log_error(Refusal::InvalidBasis)),
            (crate::scope_step::TerminalSweepGate::NoPort, _) | (_, None) => {
                return Ok(TerminalKeySweepPage { retired: Vec::new(), next_after: after, saw_work: true, reconciliation_complete: false });
            }
            (crate::scope_step::TerminalSweepGate::Proceed, Some(port)) => port,
        };
        let limits = crate::scope_step::sweep_limits(page_limit, max_deletes, MAX_KEY_DISCOVERY_PAGE, MAX_TERMINAL_KEY_DELETES_PER_PASS);
        let page = port.unretired_page(log_address::log_id(self.db.db), after, limits.page_limit).await.map_err(retirement_error)?;
        match crate::scope_step::terminal_page_action(page.segments.is_empty(), limits.budget) {
            crate::scope_step::TerminalPageAction::Empty => {
                Ok(TerminalKeySweepPage { retired: Vec::new(), next_after: page.next_after, saw_work: false, reconciliation_complete: true })
            }
            crate::scope_step::TerminalPageAction::ZeroBudget => {
                Ok(TerminalKeySweepPage { retired: Vec::new(), next_after: after, saw_work: true, reconciliation_complete: true })
            }
            crate::scope_step::TerminalPageAction::Retire => {
                self.retire_terminal_segment_batch(ended, page.segments, attempted, limits.budget, page.next_after).await
            }
        }
    }

    /// One bounded pass through an ended node's keys. Permanent tombstones
    /// consume raw page slots even on a clean traversal. Any deletion in a
    /// prior page requires a fresh traversal before the node can be forgotten.
    pub async fn retire_remaining_keys(
        &self, inventory: &crate::JournaledEnd<EndedLog>, attempted: &mut Option<SegmentId>, prior_work: bool,
    ) -> Result<NodeKeySweep> {
        let first = attempted.is_none();
        let page = self.retire_remaining_keys_page(
            inventory, attempted, MAX_KEY_DISCOVERY_PAGE, MAX_TERMINAL_KEY_DELETES_PER_PASS,
        ).await?;
        use crate::scope_step::{Prefix, sweep_prefix};
        match sweep_prefix(page.reconciliation_complete, page.next_after, prior_work, page.saw_work) {
            Prefix::Restart => return Ok(NodeKeySweep::Restart),
            Prefix::Continue(after, saw_work) => return Ok(NodeKeySweep::Continue { after, saw_work }),
            Prefix::Last => {}
        }
        match change_step::swept(page.pass()) {
            change_step::Swept::Done => Ok(NodeKeySweep::Clean),
            change_step::Swept::Look if first => {
                let verify = self.retire_remaining_keys_page(inventory, &mut None, MAX_KEY_DISCOVERY_PAGE, 0).await?;
                Ok(if matches!(change_step::swept(verify.pass()), change_step::Swept::Done) {
                    NodeKeySweep::Clean
                } else {
                    NodeKeySweep::Restart
                })
            }
            change_step::Swept::Look | change_step::Swept::Left => Ok(NodeKeySweep::Restart),
        }
    }

    /// Authorizes one bounded live pre-barrier key-retirement pass, constructing the sealed
    /// [`PreBarrierAuthorization`] token ONLY after verifying every required safety precondition:
    /// 1. `observed` is a freshly observed `Head::Open` for `self.db`, read from the
    ///    public register and not through a restore's private view,
    /// 2. `basis` is the ledger's trim decision for `self.db`, and its checkpoint matches the publication selected by the writer
    ///    (or equals a verified same-database parked predecessor checkpoint in the walked chain),
    /// 3. The installed head reaches `barrier_parent` consuming exactly the supplied walk.
    ///    Its predecessor has a positive regional tombstone and keepers answer punctured or absent,
    /// 4. `barrier.end <= drop_limit`, and `basis` covers `drop_limit`, and
    /// 5. `birth`, `last_restore`, checkpoint segments, every walked live and tombstoned segment,
    ///    the barrier segment, and all `held_segments` are inserted into `protected`, and
    /// 6. `accounted` covers `barrier.end`. This pass runs where the drop journal does not show that every older segment
    ///    settled, and the keys that it deletes name segments it cannot place. One of them can be an installed segment whose
    ///    drop was never decided, so no other drop's account speaks for its records. Everything that this pass can delete of
    ///    the installed chain ends at or below the barrier, and there each record has a pack or is past every need, and
    /// 7. Logkeeper's `admit_covered_keys` reads the public head itself and finds the live key of every segment the
    ///    head needs above `drop_limit`. It alone decides which keys are older.
    pub async fn authorize_pre_barrier_retirement(
        &self,
        observed: HeadObservation,
        basis: &crate::TrimBasis,
        accounted: &crate::AccountedHistory,
        published: Option<&SealedCut>,
        drop_limit: Lsn,
        walked_live: &[SegmentRef],
        walked_tombstoned: &[SegmentRef],
        barrier_parent: &SegmentRef,
        held_segments: impl IntoIterator<Item = SegmentId>,
        unheld: &dyn logkeeper_contract::UnheldSource,
    ) -> Result<Option<PreBarrierAuthorization>> {
        observed.require_source(&self.db, self.scoped_heads().map(Arc::as_ref)).map_err(crate::log_error)?;
        let checkpoint = basis.checkpoint();
        let log = self.log_ref();
        if !self.retirement_walk_stands(&observed, checkpoint, published, walked_live, walked_tombstoned, barrier_parent) {
            return Ok(None);
        }
        let Some(barrier) = self.purged_predecessor(walked_tombstoned, barrier_parent, basis, accounted, drop_limit).await?
        else { return Ok(None) };
        let Some(reachability) = self.protected_walk(
            &observed, barrier.segment, checkpoint, walked_live, walked_tombstoned, held_segments,
        )? else { return Ok(None) };
        let covered = match logkeeper_contract::admit_covered_keys(
            self.head_reads().as_ref(), self.segments().as_ref(), self.segment_keys.as_ref(), &log, drop_limit, basis.named(),
            unheld, self.verifier.as_ref(),
        ).await {
            Ok(covered) => covered,
            // A moved head or a needed segment authorizes nothing in this pass.
            Err(Refusal::Needed { .. } | Refusal::NotFound | Refusal::Punctured | Refusal::Lapsed
                | Refusal::InvalidBasis | Refusal::HeadMoved { .. }) => return Ok(None),
            Err(refused) => return Err(crate::log_error(refused)),
        };
        Ok(Some(PreBarrierAuthorization {
            database: self.database(),
            domain: self.db.pool.domain.clone(),
            barrier,
            coverage: checkpoint.clone(),
            drop_limit,
            reachability,
            covered,
            observed,
        }))
    }

    fn protected_walk(
        &self, observed: &HeadObservation, barrier: SegmentId, checkpoint: &Checkpoint, walked_live: &[SegmentRef],
        walked_tombstoned: &[SegmentRef], held_segments: impl IntoIterator<Item = SegmentId>,
    ) -> Result<Option<LiveSegmentReachability>> {
        let mut protected = vec![barrier, checkpoint.genesis().id()];
        if let Some(birth) = observed.birth(&self.db).map_err(crate::log_error)? {
            protected.push(birth.witness.genesis.id());
        }
        if let Some(restore) = observed.last_restore(&self.db)? {
            protected.push(restore.sealed.genesis.id());
        }
        protected.extend(held_segments);
        Ok(LiveSegmentReachability::from_walked(&observed.head, walked_live, walked_tombstoned, protected))
    }

    async fn purged_predecessor(
        &self, walked_tombstoned: &[SegmentRef], barrier_parent: &SegmentRef, basis: &crate::TrimBasis,
        accounted: &crate::AccountedHistory, drop_limit: Lsn,
    ) -> Result<Option<PurgedBarrier>> {
        let log = self.log_ref();
        for retired in walked_tombstoned {
            if !self.log_key_state(retired.log_ref(), retired.id).await.retired()? {
                return Ok(None);
            }
        }
        let Some((segment, members, below)) = Self::barrier_link(barrier_parent, &log) else { return Ok(None) };
        let Some(bounds) = older_keys::barrier(below, barrier_parent.genesis.base.0) else { return Ok(None) };
        let barrier = PurgedBarrier { segment, base: Lsn(bounds.base), end: Lsn(bounds.end) };
        // Recovery can stop on a tombstone even during a keeper outage. A
        // destructive pass additionally needs evidence the walk really ended.
        if !key_step::opens(
            bounds, drop_limit.0, basis.covers(&log, drop_limit), accounted.covers(self.database(), barrier.end),
        )
            || !self.barrier_purged(barrier.segment, members).await?
        {
            return Ok(None);
        }
        Ok(Some(barrier))
    }

    fn barrier_link<'a>(
        barrier_parent: &'a SegmentRef, log: &LogRef,
    ) -> Option<(SegmentId, &'a [logkeeper_contract::Member], older_keys::Below)> {
        Some(match &barrier_parent.genesis.predecessor {
            logkeeper_contract::Predecessor::Segment { id, base, end, members, .. } =>
                (*id, members.as_slice(), older_keys::Below::Segment { base: base.0, end: end.0 }),
            logkeeper_contract::Predecessor::Checkpoint(cp) => {
                let header = cp.genesis();
                (header.id(), header.members.as_slice(), older_keys::Below::Checkpoint {
                    base: header.base.0, through: cp.through.0, same_database: cp.log_ref.same_log(log),
                })
            }
            _ => return None,
        })
    }

    fn retirement_walk_stands(
        &self, observed: &HeadObservation, checkpoint: &Checkpoint, published: Option<&SealedCut>,
        walked_live: &[SegmentRef], walked_tombstoned: &[SegmentRef], barrier_parent: &SegmentRef,
    ) -> bool {
        let Head::Open { genesis, .. } = &observed.head.value else {
            return false;
        };
        let checkpoint_in_chain = std::iter::once(&genesis.predecessor)
            .chain(walked_live.iter().map(|seg| &seg.genesis.predecessor))
            .chain(walked_tombstoned.iter().map(|seg| &seg.genesis.predecessor))
            .any(|pred| matches!(pred, logkeeper_contract::Predecessor::Checkpoint(cp) if cp.as_ref() == checkpoint));
        let log = self.log_ref();
        let seen = older_keys::Seen {
            public: self.require_public_head().is_ok(),
            lost: crate::lost_end::LostEnd::is_lost(&observed.head.value),
            same_database: [&genesis.log_ref, &checkpoint.log_ref, &barrier_parent.genesis.log_ref].iter().all(|named| named.same_log(&log)),
            whole: complete_walk(self.verifier.as_ref(), genesis, walked_live, walked_tombstoned, barrier_parent),
            root: match published {
                Some(cut) => older_keys::Root::Registered { of_checkpoint: *cut == SealedCut {
                    through: checkpoint.through, chain: checkpoint.chain, opaque_root_digest: checkpoint.opaque_root_digest,
                } },
                None => older_keys::Root::Unregistered { in_chain: checkpoint_in_chain },
            },
        };
        older_keys::stands(seen)
    }

    fn collect_pre_barrier_work(
        auth: &PreBarrierAuthorization,
        mut live_page: Vec<logkeeper_contract::ListedSegmentKey>,
        unretired_page: Option<UnretiredSegmentPage>,
        page_cutoff: Option<SegmentId>,
    ) -> std::collections::BTreeMap<SegmentId, Option<logkeeper_contract::DeadKey>> {
        live_page.retain(|key| !boundary_step::past_cut(key.segment.0, page_cutoff.map(|cut| cut.0)));
        let live_ids: std::collections::BTreeSet<_> = live_page.iter().map(|key| key.segment).collect();
        let mut work: std::collections::BTreeMap<_, _> = live_page.iter()
            .filter_map(|key| auth.dead_key(key).map(|dead| (key.segment, Some(dead)))).collect();
        let Some(page) = unretired_page else { return work; };
        for id in page.segments {
            if key_step::takes_up(boundary_step::past_cut(id.0, page_cutoff.map(|cut| cut.0)), auth.reachability.protects(id), live_ids.contains(&id)) {
                work.insert(id, None);
            }
        }
        work
    }

    async fn fetch_pre_barrier_work(
        &self, auth: &PreBarrierAuthorization, after: Option<SegmentId>, page_limit: usize,
    ) -> Result<(std::collections::BTreeMap<SegmentId, Option<logkeeper_contract::DeadKey>>, Option<SegmentId>, bool)> {
        let listed_page = self.segment_keys
            .list_page(log_address::log_id(self.db.db), after, page_limit, KEY_DISCOVERY_BUDGET)
            .await.map_err(segment_key_error_to_anomaly)?;
        let scope = log_address::scope_id(&self.db.pool.domain);
        let (unretired_page, has_port) = match self.retirement_inventory(&scope)? {
            Some(port) => (Some(port.unretired_page(log_address::log_id(self.db.db), after, page_limit).await.map_err(retirement_error)?), true),
            None => (None, false),
        };
        let page_cutoff = tighter_limit(listed_page.next_after, unretired_page.as_ref().and_then(|page| page.next_after));
        self.check_retirement_head(auth).await?;
        let work = Self::collect_pre_barrier_work(auth, listed_page.keys, unretired_page, page_cutoff);
        Ok((work, page_cutoff, has_port))
    }

    async fn register_pre_barrier_key<F: std::future::Future<Output = Result<crate::ListedRetirement>>>(
        &self, auth: &PreBarrierAuthorization, register: &impl Fn(SegmentId) -> F, segment: SegmentId,
    ) -> Result<()> {
        let receipt = register(segment).await?;
        if !receipt.covers(&self.log_ref(), segment, auth.barrier.base, auth.drop_limit) {
            return Err(crate::log_error(Refusal::InvalidBasis));
        }
        self.check_retirement_head(auth).await
    }

    async fn reconcile_pre_barrier_item<F: std::future::Future<Output = Result<crate::ListedRetirement>>>(
        &self, auth: &PreBarrierAuthorization, register: &impl Fn(SegmentId) -> F, segment: SegmentId,
        attempts: &mut usize,
    ) -> Result<Option<bool>> {
        let state = self.segment_key_state(&self.db, segment).await;
        match key_step::settles(state.told()) {
            key_step::Settle::Gone => return Ok(Some(true)),
            key_step::Settle::Left => return Ok(Some(false)),
            key_step::Settle::Refused => return Err(crate::log_error(match state.refusal() {
                Some(refusal) => refusal,
                None => Refusal::Unreachable,
            })),
            key_step::Settle::Reconcile => {}
        }
        *attempts += 1;
        self.register_pre_barrier_key(auth, register, segment).await?;
        if matches!(self.follow_retirement(segment).await?, key_step::Port::Pending) { return Ok(Some(false)); }
        Ok(None)
    }

    async fn delete_pre_barrier_dead_key<F: std::future::Future<Output = Result<crate::ListedRetirement>>>(
        &self, auth: &PreBarrierAuthorization, register: &impl Fn(SegmentId) -> F,
        segment: SegmentId, dead: &logkeeper_contract::DeadKey, attempts: &mut usize,
    ) -> Result<bool> {
        *attempts += 1;
        self.register_pre_barrier_key(auth, register, segment).await?;
        self.delete_segment_key(dead).await?;
        self.log_key_state(dead.log_ref(), segment).await.retired()
    }

    async fn finish_pre_barrier_reconcile<F: std::future::Future<Output = Result<crate::ListedRetirement>>>(
        &self, auth: &PreBarrierAuthorization, register: &impl Fn(SegmentId) -> F,
        segment: SegmentId, attempts: &mut usize,
    ) -> Result<Option<bool>> {
        match self.reconcile_pre_barrier_item(auth, register, segment, attempts).await? {
            Some(true) => Ok(None),
            Some(false) => Ok(Some(false)),
            None => Ok(Some(self.segment_key_state(&self.db, segment).await.retired()?)),
        }
    }

    async fn run_pre_barrier_entry<F: std::future::Future<Output = Result<crate::ListedRetirement>>>(
        &self, auth: &PreBarrierAuthorization, register: &impl Fn(SegmentId) -> F,
        segment: SegmentId, dead: Option<logkeeper_contract::DeadKey>,
        attempts: &mut usize, retired: &mut Vec<SegmentId>, unfinished: &mut bool,
    ) -> Result<()> {
        let outcome = match dead {
            Some(dead) => Some(self.delete_pre_barrier_dead_key(auth, register, segment, &dead, attempts).await?),
            None => self.finish_pre_barrier_reconcile(auth, register, segment, attempts).await?,
        };
        match outcome {
            Some(true) => retired.push(segment),
            Some(false) => *unfinished = true,
            None => {}
        }
        Ok(())
    }

    async fn run_pre_barrier_work<F: std::future::Future<Output = Result<crate::ListedRetirement>>>(
        &self, auth: &PreBarrierAuthorization, register: impl Fn(SegmentId) -> F,
        work: std::collections::BTreeMap<SegmentId, Option<logkeeper_contract::DeadKey>>,
        attempted: &mut Option<SegmentId>, budget: usize,
    ) -> Result<(Vec<SegmentId>, bool, bool)> {
        let (mut retired, mut unfinished, mut attempts, mut stopped) = (Vec::new(), false, 0, false);
        for (segment, dead) in work {
            if matches!(
                crate::scope_step::pre_barrier_item_step(attempts, budget, dead.is_some()),
                crate::scope_step::PreBarrierItemStep::BudgetReached
            ) {
                stopped = true;
                break;
            }
            *attempted = Some(segment);
            self.run_pre_barrier_entry(auth, &register, segment, dead, &mut attempts, &mut retired, &mut unfinished).await?;
        }
        Ok((retired, unfinished, stopped))
    }

    pub async fn retire_pre_barrier_keys<F: std::future::Future<Output = Result<crate::ListedRetirement>>>(
        &self,
        auth: &PreBarrierAuthorization,
        register: impl Fn(SegmentId) -> F,
        attempted: &mut Option<SegmentId>,
        page_limit: usize,
        max_deletes: usize,
    ) -> Result<PreBarrierRetirement> {
        let after = *attempted;
        let (page_limit, budget) = match crate::scope_step::pre_barrier_gate(
            auth.database == self.database(), auth.domain == self.db.pool.domain,
            page_limit, max_deletes, MAX_KEY_DISCOVERY_PAGE, MAX_RESIDUAL_ORPHAN_DELETES_PER_PASS,
        ) {
            crate::scope_step::PreBarrierGate::ForeignScope => return Err(crate::log_error(Refusal::InvalidBasis)),
            crate::scope_step::PreBarrierGate::ZeroBudget => {
                return Ok(PreBarrierRetirement { retired: Vec::new(), next_after: after, more_remaining: true, reconciliation_complete: false, lease_deadline: None });
            }
            crate::scope_step::PreBarrierGate::Proceed { page_limit, budget } => (page_limit, budget),
        };
        let (work, page_cutoff, has_port) = self.fetch_pre_barrier_work(auth, after, page_limit).await?;
        let (retired, page_unfinished, stopped) = self.run_pre_barrier_work(auth, register, work, attempted, budget).await?;
        let lease_deadline = if retired.is_empty() { None } else { Some(self.segment_key_lease_deadline().await?) };
        let next_after = key_step::resumes_after(stopped, *attempted, page_cutoff);
        let left = key_step::left(has_port, page_unfinished, next_after.is_some());
        Ok(PreBarrierRetirement {
            retired, next_after, more_remaining: left.more, reconciliation_complete: left.complete, lease_deadline,
        })
    }

    /// The keepers are asked only once the key is gone.
    async fn barrier_purged(&self, segment: SegmentId, members: &[logkeeper_contract::Member]) -> Result<bool> {
        let state = self.segment_key_state(&self.db, segment).await;
        let key = state.told();
        if !state.retired()? { return Ok(false); }
        Ok(older_keys::purged(key, match self.segments().genesis(&self.log_ref(), segment, members).await {
            Err(Refusal::NotFound | Refusal::Punctured | Refusal::Lapsed) => older_keys::Keepers::Without,
            Ok(_) => older_keys::Keepers::Other,
            Err(refusal) => return Err(crate::log_error(refusal)),
        }))
    }

    async fn check_retirement_head(&self, auth: &PreBarrierAuthorization) -> Result<()> {
        self.require_public_head().map_err(crate::log_error)?;
        let fresh = self.observe_head().await.map_err(crate::log_error)?;
        let same_segment = matches!(
            &fresh.head.value, Head::Open { genesis, .. } if genesis.id() == auth.reachability.head_segment
        );
        match change_step::authority(
            crate::lost_end::LostEnd::is_lost(&fresh.head.value),
            fresh.head.version == auth.reachability.head_version, same_segment, fresh == auth.observed,
        ) {
            change_step::Authority::Stands => Ok(()),
            change_step::Authority::Gone => Err(crate::no_writer()),
            // Annex writes can change the register tag and held references
            // without changing the installed hot segment.
            change_step::Authority::Changed => Err(crate::log_error(Refusal::Busy)),
        }
    }

    /// Whether this node can use the keys that a roll or a takeover of the hot head on `segment` needs, just now
    /// (`logkeeper::Log::probe_keys`). Separately supplied roles have no such probe and prove nothing.
    pub async fn probe_keys(&self, segment: SegmentId) -> Result<()> {
        let log = self.view.native.as_ref().ok_or_else(|| crate::log_error(Refusal::Unreachable))?;
        log.probe_keys(&self.log_ref(), segment).await.map_err(crate::write_anomaly)
    }

    /// When no process can use a segment key any more whose regional deletion was acknowledged before this call
    /// ([`crate::WitnessedDeadline::after_segment_key`]).
    pub async fn segment_key_lease_deadline(&self) -> Result<crate::WitnessedDeadline> {
        let observed = crate::KeeperTime::new(self).witness().await?;
        crate::WitnessedDeadline::after_segment_key(observed)
    }

    pub fn scope(&self) -> Scope {
        self.db.scope()
    }

    /// Match Logkeeper's view selection, which follows the database across
    /// pools. Restore ownership below additionally requires the exact pool.
    fn restore_turn(&self) -> Option<&RestoreTurn> {
        self.view.restore.as_ref().filter(|turn| turn.db.same_log(&self.log_ref()))
    }

    fn restore_owner(&self) -> ReadResult<(&ScopedHeadRegisters, &RestoreTurn)> {
        let registers = self.scoped_heads().map(Arc::as_ref).ok_or(Refusal::InvalidBasis)?;
        let turn = self.restore_turn().filter(|turn| turn.db == self.log_ref()).ok_or(Refusal::InvalidBasis)?;
        Ok((registers, turn))
    }

    /// The same claim must authorize the writer, park and final exposure.
    pub async fn expose_restore(
        &self, retry: [u8; 32], expected: &Versioned<Head>, evidence: RecordedCut,
        rewind: Option<&crate::scoped_head::LastRestoreEvidence>,
    ) -> Result<()> {
        let (registers, turn) = self.restore_owner().map_err(crate::log_error)?;
        registers.expose_restore(turn, retry, expected, evidence, rewind).await
    }

    /// The end of a restore's segment, with the certificate that its receipt keeps as the evidence of the later park.
    async fn restore_end(&self, segment: &SegmentRef) -> Result<(Lsn, Digest32, FenceCertificate)> {
        let certificate = self.fence_requiring_holders(segment).await.map_err(restore_fence_refused)?;
        let (end, chain) = fenced_end(self.verifier.as_ref(), segment, certificate.clone())?;
        Ok((end, chain, certificate))
    }

    /// Settle the pending rewind for an erasure capture (§2.10-H.19 G11).
    /// The eraser sees only the parked predecessor, even if a private frame
    /// landed. This read supplies no ticket to cancel, append or expose it.
    pub async fn settle_private_rewind(&self) -> Result<Option<Head>> {
        use crate::scoped_head::{RestoreObservation, capture_restore};

        let Some(registers) = self.scoped_heads() else { return Ok(None); };
        let Some((base, working, unchanged)) = registers.pending_restore(&self.db).await.map_err(crate::log_error)? else {
            return Ok(None);
        };
        self.check_head(&base).map_err(crate::log_error)?;
        self.check_head(&working).map_err(crate::log_error)?;
        let corrupt = || crate::log_error(Refusal::Corrupted);
        let seen = match &working {
            Head::Open { .. } => {
                let segment = working.segment().ok_or_else(corrupt)?;
                // Only the end is learned here. No receipt keeps the certificate.
                let certificate = self.fence(&segment).await.map_err(erase_fence_refused)?;
                let (end, _) = fenced_end(self.verifier.as_ref(), &segment, certificate)?;
                RestoreObservation::Fenced { first: segment.genesis.base.0, end: end.0 }
            }
            Head::Sealed { cut, .. } => RestoreObservation::Parked(cut.through.0),
            Head::Ended { .. } => return Err(corrupt()),
        };
        let through = base.recorded().0;
        capture_restore(base, through, unchanged, seen).map(Some).ok_or_else(corrupt)
    }

    /// Ends the restore that another caller left pending on the parked head, or answers it when its record is committed.
    /// `None` leaves no pending restore: there was none, or the head is back at its parked base.
    ///
    /// The mark names its segment, and only the fence of that segment decides, no clock and no guess about the first
    /// caller. The keepers refuse the fence while they heard the segment's writer within the quiet window, and
    /// this answers Busy then. A mark that names no segment yet names no writer either, so nobody can be asked: it is
    /// released by a comparison with the exact bytes read here. The restore that loses its mark cannot seal, append or
    /// expose any more, and is refused.
    ///
    /// `decided` is the retry whose decision the caller read under its key: a receipt, which is stored only once a fence
    /// closed the segment over the record, or the word that the restore was given up. Either is written once and stays, so
    /// the fence of that restore has nothing left to decide and its keepers are not asked.
    pub async fn end_unrecorded_restore(&self, decided: Option<[u8; 32]>) -> Result<Option<CommittedRestore<'_>>> {
        use crate::scoped_head::StandingRestore;

        let Some(registers) = self.scoped_heads() else { return Ok(None) };
        let Some(standing) = registers.standing_restore(&self.db).await.map_err(crate::log_anomaly)? else { return Ok(None) };
        let StandingRestore { retry, predecessor_epoch, base, working, unstarted, claim } = standing;
        self.check_head(&base.value).map_err(crate::log_anomaly)?;
        self.check_head(&working.value).map_err(crate::log_anomaly)?;
        let open = working.value.segment();
        let stands = Self::standing_decision(&working.value, open.is_some(), unstarted, decided == Some(retry));
        match (stands, open) {
            (end_step::Standing::Withdraw, _) => {
                claim.cancel_unstarted().await.map_err(crate::log_anomaly)?;
                return Ok(None);
            }
            (end_step::Standing::Corrupt, _) | (end_step::Standing::AskFence, None) =>
                return Err(crate::log_anomaly(Refusal::Corrupted)),
            (end_step::Standing::AskFence, Some(segment)) => {
                if self.cancel_empty_restore(&claim, &segment).await? { return Ok(None); }
            }
            (end_step::Standing::Committed, _) => {}
        }
        Ok(Some(CommittedRestore { retry, predecessor_epoch, base, working, claim, decided: Decided(()) }))
    }

    async fn cancel_empty_restore(&self, claim: &RestoreClaim<'_>, segment: &SegmentRef) -> Result<bool> {
        let private = self.for_restore(claim).map_err(crate::log_anomaly)?;
        let owner = Some(private.restore_owner().map_err(crate::log_anomaly)?);
        let (end, chain, certificate) = private.restore_end(segment).await?;
        let fence = RestoreFence { owner, segment, end, chain, certificate };
        if fence.settled()? == crate::scoped_head::RestoreEnd::Empty {
            fence.cancel_empty().await.map_err(crate::log_anomaly)?;
            return Ok(true);
        }
        Ok(false)
    }

    fn standing_decision(working: &Head, open: bool, unstarted: bool, decided: bool) -> end_step::Standing {
        let left = match working {
            Head::Ended { .. } => end_step::Working::Ended,
            _ if open => end_step::Working::Open { decided },
            _ => end_step::Working::Parked,
        };
        end_step::standing(unstarted, left)
    }

    /// The retry of the restore that hides this database's head.
    pub async fn standing_retry(&self) -> Result<Option<[u8; 32]>> {
        let Some(registers) = self.scoped_heads() else { return Ok(None) };
        Ok(registers.standing_restore(&self.db).await.map_err(crate::log_anomaly)?.map(|standing| standing.retry))
    }

    /// Makes sure that no restore which read this parked head before now can still hide it. Busy when one hides it already.
    /// A due that a restore armed calls this before it ends, so no restore outlives its due unseen.
    pub async fn withdraw_unmarked_restores(&self) -> ReadResult<()> {
        match self.scoped_heads() {
            Some(registers) => registers.withdraw_unmarked_restores(&self.db).await,
            None => Ok(()),
        }
    }

    /// Judges the restore that hides this database's head under an operator's `evidence` of lost keepers. It releases
    /// nothing. The surviving members are fenced first, and Logkeeper's own rule for a lost segment then decides over one
    /// round of signed positions ([`LossCertificate::verify`]): every member that the evidence does not name must be fenced,
    /// and a named one that answers refutes it.
    /// Fresh evidence: the certificate is made of this round.
    pub async fn hidden_restore(&self, evidence: &LossEvidence) -> Result<HiddenRestore<'_>> {
        let Some(registers) = self.scoped_heads() else { return Ok(HiddenRestore::Settles) };
        let Some(standing) = registers.standing_restore(&self.db).await.map_err(crate::log_anomaly)? else {
            return Ok(HiddenRestore::Settles);
        };
        self.check_head(&standing.base.value).map_err(crate::log_anomaly)?;
        self.check_head(&standing.working.value).map_err(crate::log_anomaly)?;
        match standing.working.value.segment() {
            Some(segment) => self.judge_hidden_restore(standing, segment, evidence).await,
            None => Ok(HiddenRestore::Settles),
        }
    }

    /// Fences the open `segment` of the restore, and judges it lost only when no quorum of its keepers answers.
    async fn judge_hidden_restore<'a>(
        &'a self, standing: crate::scoped_head::StandingRestore<'a>, segment: SegmentRef, evidence: &LossEvidence,
    ) -> Result<HiddenRestore<'a>> {
        let crate::scoped_head::StandingRestore { retry, base, working, claim, .. } = standing;
        let private = self.for_restore(&claim).map_err(crate::log_anomaly)?;
        match private.fence(&segment).await {
            Ok(_) => return Ok(HiddenRestore::Settles),
            Err(WriteError::Unknown(unknown)) if matches!(unknown.cause, UnknownCause::Keepers) => {}
            Err(error) => return Err(restore_fence_refused(error)),
        }
        let stamps = match private.segments().quorum_fence(&segment).await.map_err(crate::log_anomaly)? {
            QuorumFenceOutcome::Certified(_) => return Ok(HiddenRestore::Settles),
            QuorumFenceOutcome::Unknown { stamps } => stamps,
        };
        let certificate = LossCertificate {
            segment: segment.id, round: working.version.0, members: segment.genesis.members.clone(),
            evidence: evidence.clone(), fences: FenceCertificate { replies: stamps.stamps },
        };
        Ok(match GivenUp::by_loss(&certificate, &segment, working.version, self.verifier.as_ref()) {
            Ok(given_up) => HiddenRestore::Lost(LostRestore { retry, base, segment, claim, given_up }),
            Err(refusal) => HiddenRestore::Unproven { refusal, segment },
        })
    }

    /// Fence one restore attempt. A scoped cancellation always carries
    /// the authenticated segment and the initiating turn through readback.
    pub async fn fence_restore<'a>(&'a self, segment: &'a SegmentRef) -> Result<RestoreFence<'a>> {
        if !segment.consistent() || *segment.log_ref() != self.log_ref() {
            return Err(crate::log_anomaly(Refusal::Corrupted));
        }
        let owner = self.scoped_heads().map(|_| self.restore_owner()).transpose().map_err(crate::log_anomaly)?;
        let (end, chain, certificate) = self.restore_end(segment).await?;
        Ok(RestoreFence { owner, segment, end, chain, certificate })
    }

    /// The acquired register claim fixes the private view for all
    /// reads, seals and writer rolls, including lost-response retries.
    pub fn for_restore(&self, claim: &RestoreClaim<'_>) -> ReadResult<Self> {
        let registers = self.scoped_heads().ok_or(Refusal::InvalidBasis)?;
        let turn = claim.turn(registers, &self.db)?;
        self.under(registers, turn)
    }

    /// The parked base under the restore that hides this database's head, for a Drop. `None` when no restore hides it.
    /// It asks no keeper and changes nothing.
    pub async fn hidden_base(&self) -> Result<Option<HiddenBase>> {
        let Some(registers) = self.scoped_heads() else { return Ok(None) };
        let Some((retry, base, working, turn)) = registers.ending(&self.db).await.map_err(crate::log_anomaly)? else { return Ok(None) };
        self.check_head(&base.head.value).map_err(crate::log_anomaly)?;
        self.check_head(&working.value).map_err(crate::log_anomaly)?;
        let log = self.under(registers, turn).map_err(crate::log_anomaly)?;
        Ok(Some(HiddenBase { retry, base, working, log }))
    }

    /// This log with every head read and every seal under `turn`.
    fn under(&self, registers: &Arc<ScopedHeadRegisters>, turn: RestoreTurn) -> ReadResult<Self> {
        let input = turn.register_input();
        let native = Arc::new(registers.restore_log(&turn.db, input.clone())?);
        Ok(Self {
            view: LogView {
                heads: HeadActs::new(Arc::new(ScopedHeads {
                    inner: native.clone(), registers: registers.clone(), register_input: Some((turn.db.clone(), input)),
                })),
                head_reads: native.clone(),
                segments: native.clone(),
                maintenance: native.clone(),
                native: Some(native),
                registers: HeadAuthority::Scoped(registers.clone()),
                restore: Some(turn),
            },
            ..self.clone()
        })
    }

    /// A linearizable read of the head register: `NotFound` if it was never created.
    pub async fn head(&self) -> ReadResult<Versioned<Head>> {
        if let Some(turn) = self.restore_turn() {
            let registers = self.scoped_heads().ok_or(Refusal::InvalidBasis)?;
            return Ok(registers.read(&self.db, Some(turn)).await?.into_head());
        }
        self.head_reads().head(&self.log_ref()).await?.ok_or(Refusal::NotFound)
    }

    pub async fn head_with_epoch(&self) -> ReadResult<(Versioned<Head>, WriterEpoch)> {
        let observed = self.observe_head().await?;
        let epoch = observed.writer_epoch;
        Ok((observed.into_head(), epoch))
    }

    pub async fn observe_head(&self) -> ReadResult<HeadObservation> {
        if let Some(registers) = self.scoped_heads() { return registers.read(&self.db, self.restore_turn()).await; }
        let head = self.head().await?;
        let version = head.version;
        Ok(HeadObservation::unregistered(crate::scoped_head::HeadProjection::from_parts(
            head, WriterEpoch(version.0), version, RecordedCut::default(),
        )))
    }

    pub async fn seal_parked(&self, version: HeadVersion, next: ParkedRoot, cut: RecordedCut) -> WriteResult<Versioned<Head>> {
        self.seal_park(version, next, cut, Selection::Kept, None, None, None).await
    }

    /// Parks at an exact predecessor and publishes the prepared standing in that same keeper CAS.
    pub async fn seal_parked_with_standing(
        &self, version: HeadVersion, next: ParkedRoot, cut: RecordedCut, standing: Bytes,
    ) -> WriteResult<Versioned<Head>> {
        self.scoped_heads().ok_or(Refusal::InvalidBasis)?;
        self.seal_park(version, next, cut, Selection::Standing(standing), None, None, None).await
    }

    /// Ends the source writer and selects the Move envelope in the same keeper CAS.
    pub async fn seal_parked_for_move(
        &self, version: HeadVersion, next: ParkedRoot, cut: RecordedCut, id: Uuid, body: Bytes,
    ) -> WriteResult<Versioned<Head>> {
        self.scoped_heads().ok_or(Refusal::InvalidBasis)?;
        self.seal_park(version, next, cut, Selection::Move(Control::moving(id, &body)), None, None, None).await
    }

    /// Parks a rewind with the row deadlines it returns. `standing` replaces the standing of the parked base, in the write
    /// that parks the rewind, so the head that shows the restored state never shows the old standing.
    ///
    /// `kept` is the end that the restore's receipt holds. The fence ran before that receipt was stored, so a scoped head is
    /// parked by Logkeeper without asking a keeper of the private segment again. An unscoped log fences live.
    pub async fn seal_parked_rewind(
        &self, version: HeadVersion, next: ParkedRoot, cut: RecordedCut, row_deadlines: Option<RootsStep>, standing: Option<Bytes>,
        kept: &crate::KeptEnd,
    ) -> WriteResult<Versioned<Head>> {
        if !next.matches_rewind(kept) { return Err(Refusal::InvalidBasis.into()); }
        let control = match standing {
            None => Selection::Kept,
            Some(standing) => {
                self.restore_owner()?;
                Selection::Standing(standing)
            }
        };
        self.seal_park(version, next, cut, control, row_deadlines, None, Some(kept)).await
    }

    /// A stamp can be the first frame in the database. Its birth
    /// evidence must become recoverable with the parked image.
    pub async fn seal_parked_with_birth(
        &self, version: HeadVersion, next: ParkedRoot, cut: RecordedCut, birth: &crate::sealed_frame::SealedBirth,
    ) -> WriteResult<Versioned<Head>> {
        self.restore_owner()?;
        self.seal_park(version, next, cut, Selection::Kept, None, Some(birth), None).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn seal_park(
        &self, version: HeadVersion, next: ParkedRoot, cut: RecordedCut, selection: Selection,
        row_deadlines: Option<RootsStep>, birth: Option<&crate::sealed_frame::SealedBirth>, kept: Option<&crate::KeptEnd>,
    ) -> WriteResult<Versioned<Head>> {
        let (through, last_masking, next) = (next.through(), next.last_masking(), next.into_next());
        let decides = self.park_exact(&selection)?;
        let mut observed = self.observe_head().await?;
        for _ in 0..MAX_ANNEX_RETRY {
            self.check_park_predecessor(&observed, version, decides).await?;
            let expected = observed.head.version;
            let envelope = self.prepare_park(
                &observed, self.seal_envelope(expected, next.clone()), last_masking, through, row_deadlines, &selection, cut, birth,
            ).await?;
            let route = self.park_route(kept);
            let parked = self.heads().replace(route, envelope).await.map(Sealed::into_head);
            match parked {
                Err(WriteError::Definite(Refusal::HeadMoved { current })) if crate::scope_step::park_retries_move(true, decides) => {
                    observed = self.refresh_seal_predecessor(observed, current).await?;
                }
                result => return result,
            }
        }
        Err(Refusal::Busy.into())
    }

    fn park_route(&self, kept: Option<&crate::KeptEnd>) -> Route {
        match (kept, self.scoped_heads()) {
            (Some(kept), Some(_)) => Route::ParkFromFence(Box::new(kept.checkpoint().clone())),
            _ => Route::Park,
        }
    }

    fn park_exact(&self, selection: &Selection) -> WriteResult<bool> {
        match end_step::parks(selection.standing(), self.restore_turn().is_some()) {
            end_step::Park::Refused => return Err(Refusal::InvalidBasis.into()),
            end_step::Park::Exact => Ok(true),
            end_step::Park::Follows => Ok(false),
        }
    }

    async fn prepare_park(
        &self, observed: &HeadObservation, mut envelope: SealEnvelope, last_masking: Lsn, through: Lsn,
        row_deadlines: Option<RootsStep>, selection: &Selection, cut: RecordedCut, birth: Option<&crate::sealed_frame::SealedBirth>,
    ) -> WriteResult<SealEnvelope> {
        let mut annex = self.read_annex(&observed.head).await?;
        annex.last_masking = annex.last_masking.max(last_masking);
        if let Some(registers) = self.scoped_heads() {
            let decided = crate::deadline::decided_row_deadline_roots(
                self.segments().as_ref(), &self.db, &observed.head.value, Some(through), &annex, self.verifier.now().replication(),
            ).await?;
            annex.row_deadlines = match row_deadlines {
                None => decided,
                Some(step) => crate::deadline::step_over(step, decided).ok_or(Refusal::InvalidBasis)?,
            };
            annex.row_deadline_append = None;
            match selection {
                Selection::Kept => {}
                Selection::Standing(standing) => annex.control = Control::standing(standing.clone()),
                Selection::Move(control) => annex.control = Some(control.clone()),
            }
            envelope = envelope.with_annex(annex.encode()?);
            envelope.check()?;
            registers.prepare_park_cut(&envelope, cut, birth.map(|proof| (&observed.head, proof))).await?;
        } else {
            envelope = envelope.with_annex(annex.encode()?);
        }
        Ok(envelope)
    }

    async fn check_park_predecessor(&self, observed: &HeadObservation, version: HeadVersion, decides: bool) -> WriteResult<()> {
        if decides {
            check_seal_predecessor(&observed.head, version)?;
        } else {
            Self::require_same_seal(observed, version)?;
        }
        self.require_open_seal(&observed.head).await?;
        if decides { Self::require_move_room(&observed.head)?; }
        Ok(())
    }

    pub async fn begin_resume(&self, observed: &HeadObservation, standing: Bytes) -> WriteResult<Versioned<Head>> {
        observed.require_source(&self.db, self.scoped_heads().map(Arc::as_ref))?;
        let registers = self.scoped_heads().ok_or(Refusal::InvalidBasis)?;
        registers.commit_exact_control(&self.db, observed, ControlBasis::Unfenced, Some(Control::Resume(standing))).await
    }

    /// Selects a suspended Standing over the parked head `observed`. The head keeps its cut, its writer epoch and its last
    /// seal, and its version advances. A wake that seals first moves the head, and then nothing is suspended.
    pub async fn suspend_parked(&self, observed: &HeadObservation, standing: Bytes) -> WriteResult<Versioned<Head>> {
        observed.require_source(&self.db, self.scoped_heads().map(Arc::as_ref))?;
        let registers = self.scoped_heads().ok_or(Refusal::InvalidBasis)?;
        if !end_step::takes(end_step::Write::Suspend, state(&observed.head.value)) { return Err(Refusal::InvalidBasis.into()); }
        registers.commit_exact_control(&self.db, observed, ControlBasis::Unfenced, Control::standing(standing)).await
    }

    pub async fn complete_resume(&self, observed: &HeadObservation, standing: Bytes) -> WriteResult<Versioned<Head>> {
        observed.require_source(&self.db, self.scoped_heads().map(Arc::as_ref))?;
        let registers = self.scoped_heads().ok_or(Refusal::InvalidBasis)?;
        if !end_step::takes(end_step::Write::Resumed, state(&observed.head.value)) { return Err(Refusal::InvalidBasis.into()); }
        registers.commit_exact_control(&self.db, observed, ControlBasis::Resuming, Control::standing(standing)).await
    }

    /// Records an incident against the pending Resume and releases its selection, so that the quarantine can be resolved.
    pub async fn quarantine_resume(&self, observed: &HeadObservation, standing: Bytes) -> WriteResult<Versioned<Head>> {
        observed.require_source(&self.db, self.scoped_heads().map(Arc::as_ref))?;
        let registers = self.scoped_heads().ok_or(Refusal::InvalidBasis)?;
        registers.commit_exact_control(&self.db, observed, ControlBasis::Resuming, Control::standing(standing)).await
    }

    pub async fn resume_seat_at(&self, observed: &HeadObservation) -> WriteResult<ResumeSeat> {
        observed.require_source(&self.db, self.scoped_heads().map(Arc::as_ref))?;
        let registers = self.scoped_heads().ok_or(Refusal::InvalidBasis)?;
        let predecessor = &observed.head;
        let control = self.resume_control(predecessor)?;
        let next = Next::Open { checkpoint: None, last_allowed: None };
        let envelope = self.seal_envelope(predecessor.version, next.clone()).with_annex(predecessor.annex.clone());
        let installed = HeadVersion(next_u64(predecessor.version.0, || Refusal::Exhausted)?);
        match self.heads().replace(Route::Resume, envelope.clone()).await {
            Ok(Sealed::Hot { head, writer }) => Ok(ResumeSeat::Installed { head, writer }),
            Ok(Sealed::Settled(_)) => Err(Refusal::Corrupted.into()),
            // Settled by Logkeeper's one judgment (`Next::settle_unknown`, SPEC §9.4). The selection is RTDB's: the
            // seal at `installed` opened that writer epoch in this pool from this prepared Resume. A replay holds no
            // writer; the caller answers the committed head. `HeadMoved` is read for too: an earlier wake of this
            // Resume (a retried request) sent an interchangeable envelope, the same predecessor and selected control,
            // which may be the head. Anything short of `Landed` keeps this send's own answer: `Unknown` stays unknown
            // (`Resend`, `Stale`, `Superseded` and an unreadable head decide nothing), and a definite `HeadMoved` is
            // this send's own refusal, with no send of this call in doubt.
            Err(error @ (WriteError::Definite(Refusal::HeadMoved { .. }) | WriteError::Unknown(_))) => {
                self.replayed_resume(predecessor, installed, next, &envelope, registers, &control).await.ok_or(error)
            }
            Err(error) => Err(error),
        }
    }

    async fn replayed_resume(
        &self, predecessor: &Versioned<Head>, installed: HeadVersion, next: Next, envelope: &SealEnvelope,
        registers: &ScopedHeadRegisters, control: &Control,
    ) -> Option<ResumeSeat> {
        if let Ok(current) = self.observe_head().await
            && end_step::is_this_wake(
                current.writer_epoch.0, installed.0, self.holds_pool(&current.head),
                next.settle_unknown(predecessor.version, &current.head, current.last_seal) == SealSettlement::Landed,
            )
            && registers.prepared_resume(envelope, control).await.unwrap_or(false)
        {
            let mut replayed = current.into_head();
            replayed.version = installed;
            replayed.annex = predecessor.annex.clone();
            return Some(ResumeSeat::Replayed(replayed));
        }
        None
    }

    fn resume_control(&self, predecessor: &Versioned<Head>) -> WriteResult<Control> {
        if matches!(&predecessor.value, Head::Open { .. }) {
            return Err(crate::scoped_head::resume_refusal().into());
        }
        let annex = HeadAnnex::decode(&predecessor.annex).ok_or(Refusal::Corrupted)?;
        let control = annex.selected_control(ControlKind::Resume).ok_or(Refusal::InvalidBasis)?;
        if !crate::scoped_head::resume_basis(matches!(&predecessor.value, Head::Sealed { .. }), self.holds_pool(predecessor)) {
            return Err(Refusal::InvalidBasis.into());
        }
        Ok(control.clone())
    }

    pub async fn move_control(&self, head: &Versioned<Head>) -> ReadResult<Option<(Uuid, Bytes)>> {
        if self.scoped_heads().is_none() { return Ok(None); }
        let annex = HeadAnnex::decode(&head.annex).ok_or(Refusal::Corrupted)?;
        annex.selected_control(ControlKind::Move).map(|control| control.as_move().ok_or(Refusal::Corrupted)).transpose()
    }

    pub async fn require_not_moving(&self, head: &Versioned<Head>) -> ReadResult<()> {
        match self.move_control(head).await? {
            Some((id, _)) => Err(crate::scoped_head::move_refusal(id)),
            None => Ok(()),
        }
    }

    /// A Move may start on `head` only with room for its fence, adoption and finish and the End after them. The
    /// source checks before it stops its writer or records anything; the fencing write decides again.
    pub fn require_move_room(head: &Versioned<Head>) -> ReadResult<()> {
        crate::head_annex::control::has_room(head.version.0, ControlKind::Move, false, true).then_some(()).ok_or(Refusal::Exhausted)
    }

    pub async fn fence_parked_for_move(
        &self, observed: &HeadObservation, id: Uuid, body: Bytes,
    ) -> WriteResult<Versioned<Head>> {
        observed.require_source(&self.db, self.scoped_heads().map(Arc::as_ref))?;
        let registers = self.scoped_heads().ok_or(Refusal::InvalidBasis)?;
        registers.commit_exact_control(&self.db, observed, ControlBasis::Unfenced, Some(Control::moving(id, &body))).await
    }

    pub async fn finish_move(
        &self, observed: &HeadObservation, id: Uuid, standing: Bytes,
    ) -> WriteResult<Versioned<Head>> {
        observed.require_source(&self.db, self.scoped_heads().map(Arc::as_ref))?;
        let registers = self.scoped_heads().ok_or(Refusal::InvalidBasis)?;
        registers.commit_exact_control(&self.db, observed, ControlBasis::Moving(id.as_u128()), Control::standing(standing)).await
    }

    pub async fn revise_move(
        &self, observed: &HeadObservation, id: Uuid, body: Bytes,
    ) -> WriteResult<Versioned<Head>> {
        observed.require_source(&self.db, self.scoped_heads().map(Arc::as_ref))?;
        let registers = self.scoped_heads().ok_or(Refusal::InvalidBasis)?;
        registers.commit_exact_control(&self.db, observed, ControlBasis::Moving(id.as_u128()), Some(Control::moving(id, &body))).await
    }

    pub async fn adopt_move_at(&self, observed: &HeadObservation, id: Uuid) -> WriteResult<Sealed> {
        let registers = self.scoped_heads().ok_or(Refusal::InvalidBasis)?;
        let control = registers.move_seal_control(&self.db, observed, id).await?;
        let next = Next::Move { to: log_address::group_id(&self.db.pool) };
        let envelope = self.seal_envelope(observed.head.version, next).with_register_input(RegisterInput::Move(control).encode());
        self.heads().replace(Route::Move, envelope).await
    }

    pub async fn seal(&self, version: HeadVersion, next: Next) -> WriteResult<Sealed> {
        self.seal_over_annex_changes(version, next, Route::Seal, None).await
    }

    /// Takes over the head whose control section the caller read in `decided`. The seal follows a floor, deadline or
    /// lineage edit, but a change of the control section is a fact the caller never judged: it answers `HeadMoved`.
    pub async fn seal_hot_decided(&self, decided: &Versioned<Head>) -> WriteResult<Sealed> {
        let next = Next::Open { checkpoint: None, last_allowed: None };
        self.seal_over_annex_changes(decided.version, next, Route::Decided, Some(decided)).await
    }

    /// Seats a successor at the handed-off open revision. An annex edit invalidates the selection.
    pub async fn seal_hot_at(&self, expected: HeadVersion) -> WriteResult<Sealed> {
        let (head, envelope) = self.hot_envelope_at(expected).await?;
        let settled = self.settle_at_fence(&head, envelope.next(), None).await?;
        self.heads().replace(Route::HandOff, with_settled(envelope, settled)).await
    }

    /// Never reprepare a quarantine decision over an intervening annex write.
    ///
    /// The seal ends the segment at `held`, where a plain fence may end it elsewhere, and Logkeeper takes no annex with it. So
    /// a reservation stays on the head, and the caller settles it with [`Self::settle_inherited_reservation`].
    pub async fn recover_hot_at(&self, expected: HeadVersion, held: BatchSeal) -> WriteResult<Sealed> {
        self.heads().replace(Route::Recover(held), self.hot_envelope_at(expected).await?.1).await
    }

    /// Settles the reservation that a recovered head keeps from the segment before it. One at or above the base of the open
    /// segment is that segment's own, and the seal that leaves the segment settles it.
    pub async fn settle_inherited_reservation(&self, head: Versioned<Head>) -> WriteResult<Versioned<Head>> {
        let Head::Open { genesis, .. } = &head.value else { return Ok(head) };
        if self.inherited_reservation(genesis.base, &self.read_annex(&head).await?) {
            return self.settle_row_deadline_append(head).await;
        }
        Ok(head)
    }

    fn inherited_reservation(&self, base: Lsn, annex: &HeadAnnex) -> bool {
        annex.row_deadline_append.is_some_and(|append| !crate::deadline::reserved_within(append, base))
    }

    async fn hot_envelope_at(&self, expected: HeadVersion) -> WriteResult<(Versioned<Head>, SealEnvelope)> {
        let observed = self.observe_head().await?;
        check_seal_predecessor(&observed.head, expected)?;
        if !end_step::takes(end_step::Write::HandOff, state(&observed.head.value)) { return Err(Refusal::InvalidBasis.into()); }
        self.require_open_seal(&observed.head).await?;
        self.check_cell_writer().await?;
        let envelope = self.seal_envelope(expected, Next::Open { checkpoint: None, last_allowed: None });
        Ok((observed.into_head(), envelope))
    }

    pub(crate) async fn seal_roll(&self, version: HeadVersion, from: SegmentId) -> WriteResult<Sealed> {
        self.seal_roll_with(version, from, None).await
    }

    async fn seal_roll_with(&self, version: HeadVersion, from: SegmentId, checkpoint: Option<Checkpoint>) -> WriteResult<Sealed> {
        let next = Next::Open { checkpoint, last_allowed: None };
        self.seal_over_annex_changes(version, next, Route::Roll(from), None).await
    }

    /// Rolls `writer` off its segment ([`Writer::reseal`]). Logkeeper takes the head's annex through that roll unread, so
    /// where the head reserves a row-deadline append this seals the roll itself, with the reservation settled at the fenced
    /// end. Once that began, a refusal does not give the writer back.
    pub async fn reseal(
        &self, writer: Box<dyn Writer>, handover: Option<RootedCheckpoint>,
    ) -> std::result::Result<Box<dyn Writer>, ResealFailed> {
        let checkpoint = handover.map(RootedCheckpoint::into_checkpoint);
        let version = match self.reserved_at(writer.segment().id).await {
            Ok(Some(version)) => version,
            Ok(None) => return writer.reseal(checkpoint).await,
            Err(refusal) => return Err(ResealFailed { error: refusal.into(), writer: Some(writer) }),
        };
        // The writer keeps its keys until the seal is over. With them the fences are its holder's and wait for no silence.
        let error = match self.seal_roll_with(version, writer.segment().id, checkpoint).await {
            Ok(Sealed::Hot { writer, .. }) => return Ok(writer),
            Ok(Sealed::Settled(_)) => Refusal::Corrupted.into(),
            Err(error) => error,
        };
        Err(ResealFailed { error, writer: None })
    }

    /// The version of the head where it names `segment` and reserves a row-deadline append.
    async fn reserved_at(&self, segment: SegmentId) -> ReadResult<Option<HeadVersion>> {
        if self.scoped_heads().is_none() { return Ok(None); }
        let head = self.head().await?;
        if head.value.segment().is_none_or(|open| open.id != segment) { return Ok(None); }
        let annex = HeadAnnex::decode(&head.annex).ok_or(Refusal::Corrupted)?;
        Ok(database_scope_w31_step::reservation_version(
            annex.has_pending_row_deadline_append(), head.version.0,
        ).map(HeadVersion))
    }

    /// The annex that a new segment over the open `head` takes, where `head` reserves a row-deadline append. The reservation is
    /// decided at the fenced end of the segment. The seal fences again and finds the same end, and it goes over exactly the
    /// version of `head`, so an annex written since then refuses it. `rolls` is the segment that a roll leaves.
    async fn settle_at_fence(
        &self, head: &Versioned<Head>, next: &Next, rolls: Option<SegmentId>,
    ) -> WriteResult<Option<Bytes>> {
        if !database_scope_w31_step::settles_on_open(self.scoped_heads().is_some(), matches!(next, Next::Open { .. })) {
            return Ok(None);
        }
        let Some(segment) = head.value.segment() else { return Ok(None) };
        let mut annex = self.read_annex(head).await?;
        if annex.row_deadline_append.is_none() { return Ok(None); }
        if rolls.is_some_and(|from| from != segment.id) { return Err(Refusal::InvalidBasis.into()); }
        let replication = self.verifier.now().replication();
        let (end, _, quorum) = self.fence(&segment).await?.check(&segment, self.verifier.now())?;
        if !quorum { return Err(Refusal::InvalidFence.into()); }
        annex.row_deadlines = crate::deadline::decided_row_deadline_roots(
            self.segments().as_ref(), &self.db, &head.value, Some(end), &annex, replication,
        ).await?;
        annex.row_deadline_append = None;
        Ok(Some(annex.encode()?))
    }

    async fn prepare_seal_over_annex(
        &self, observed: &HeadObservation, version: HeadVersion, next: &Next, decided: Option<&Versioned<Head>>,
    ) -> WriteResult<SealEnvelope> {
        Self::require_same_seal(observed, version)?;
        if let Some(decided) = decided { Self::require_same_control(decided, &observed.head)?; }
        self.require_open_seal(&observed.head).await?;
        self.check_cell_writer().await?;
        Ok(self.seal_envelope(observed.head.version, next.clone()))
    }

    async fn seal_over_annex_changes(
        &self, version: HeadVersion, next: Next, route: Route, decided: Option<&Versioned<Head>>,
    ) -> WriteResult<Sealed> {
        if end_step::needs_its_control(self.scoped_heads().is_some(), head_acts::after(&next)) {
            return Err(Refusal::InvalidBasis.into());
        }
        let rolls = match &route { Route::Roll(from) => Some(*from), _ => None };
        let mut observed = self.observe_head().await?;
        for _ in 0..MAX_ANNEX_RETRY {
            let envelope = self.prepare_seal_over_annex(&observed, version, &next, decided).await?;
            let settled = self.settle_at_fence(&observed.head, &next, rolls).await?;
            match self.heads().replace(route.clone(), with_settled(envelope, settled)).await {
                Err(WriteError::Definite(Refusal::HeadMoved { current })) => {
                    observed = self.refresh_seal_predecessor(observed, current).await?;
                }
                result => return result,
            }
        }
        Err(Refusal::Busy.into())
    }

    /// Ends the log at the exact predecessor, and selects `evidence` in the same write.
    ///
    /// `last_masking` is the last record of the log at its end that masks earlier ones. The annex keeps the greater of it and
    /// its own. A caller that does not know it passes the end.
    pub async fn seal_terminal_at(
        &self, version: HeadVersion, ending: LogEnding, last_masking: Lsn, evidence: Bytes,
    ) -> WriteResult<Sealed> {
        let envelope = self.prepare_terminal_at(version, ending, last_masking, evidence).await?;
        // An End without a root is written only after the register asked the keepers of the segment it gives up.
        let _asker = self.scoped_heads().map(|registers| registers.bind_loss_asker(self.clone()));
        self.heads().replace(Route::End, envelope).await
    }

    /// The incident and the keeper fence must select one batch in the same End CAS.
    pub async fn seal_held_terminal_at(
        &self, version: HeadVersion, held: BatchSeal, last_masking: Lsn, evidence: Bytes,
    ) -> WriteResult<Sealed> {
        let envelope = self.prepare_terminal_at(version, LogEnding::Drop { through: held.last }, last_masking, evidence).await?;
        self.heads().replace(Route::EndHeld(held), envelope).await
    }

    async fn prepare_terminal_at(
        &self, version: HeadVersion, ending: LogEnding, last_masking: Lsn, evidence: Bytes,
    ) -> WriteResult<SealEnvelope> {
        let registers = self.scoped_heads().ok_or(Refusal::InvalidBasis)?;
        let (ending, succession) = ending.into_ending();
        // A restore's own turn ends nothing, so an ordinary End waits for it.
        let ending_turn = self.restore_turn().filter(|turn| turn.ends());
        let observed = registers.read(&self.db, ending_turn).await?;
        check_seal_predecessor(&observed.head, version)?;
        self.require_open_seal(&observed.head).await?;
        let mut annex = self.read_annex(&observed.head).await?;
        match &ending {
            Ending::Closed { expected_end, .. } => {
                let roots = crate::deadline::decided_row_deadline_roots(
                    self.segments().as_ref(), &self.db, &observed.head.value, Some(*expected_end), &annex, self.verifier.now().replication(),
                ).await?;
                annex.retained_deadline_slots = roots.slots;
                annex.row_deadlines = RowDeadlineRoots { slots: None, fired: roots.fired };
            }
            // An ended head takes no settlement, so a reservation left here would keep every later review waiting.
            Ending::Lost { durable, .. } => {
                annex.row_deadlines = self.lost_roots(
                    &observed.head.value, &annex, durable.as_ref().map(|checkpoint| checkpoint.through),
                ).await?;
            }
        }
        annex.row_deadline_append = None;
        annex.last_masking = annex.last_masking.max(last_masking);
        annex.succession = succession;
        // The head shows the order from the same write that ends it.
        annex.end_order = crate::end_order::stated_order(&evidence)?;
        annex.control = Some(Control::Terminal { digest: registers.keep_evidence(&self.db, EvidenceKind::Terminal, evidence).await? });
        Ok(self.seal_envelope(version, Next::End(ending)).with_annex(annex.encode()?))
    }

    /// The deadline roots that a declared loss of the open segment leaves, without a read of that segment. A reservation that
    /// the recovery of a held batch left below it belongs to its predecessor, which is not lost.
    pub(crate) async fn lost_roots(&self, head: &Head, annex: &HeadAnnex, durable: Option<Lsn>) -> ReadResult<RowDeadlineRoots> {
        if let Head::Open { genesis, .. } = head && self.inherited_reservation(genesis.base, annex) {
            return crate::deadline::decided_row_deadline_roots(
                self.segments().as_ref(), &self.db, head, Some(genesis.predecessor_end()), annex, self.verifier.now().replication(),
            ).await;
        }
        crate::deadline::roots_at_durable_point(head, annex, durable)
    }

    fn seal_envelope(&self, expected: HeadVersion, next: Next) -> SealEnvelope {
        let envelope = SealEnvelope::new(&self.log_ref(), expected, next);
        match self.restore_turn() {
            Some(turn) => envelope.with_register_input(turn.register_input()),
            None => envelope,
        }
    }

    fn require_same_seal(observed: &HeadObservation, expected: HeadVersion) -> ReadResult<()> {
        if change_step::same_seal(expected.0, observed.last_seal.0, observed.head.version.0) {
            return check_seal_predecessor(&observed.head, observed.head.version);
        }
        check_seal_predecessor(&observed.head, expected)
    }

    fn require_same_control(decided: &Versioned<Head>, current: &Versioned<Head>) -> ReadResult<()> {
        let annex = |head: &Versioned<Head>| HeadAnnex::decode(&head.annex).ok_or(Refusal::Corrupted);
        if annex(decided)?.control == annex(current)?.control { return Ok(()); }
        Err(Refusal::HeadMoved { current: Box::new(current.clone()) })
    }

    async fn require_open_seal(&self, current: &Versioned<Head>) -> ReadResult<()> {
        if !self.holds_pool(current) && self.scoped_heads().is_some() {
            return Err(Refusal::HeadMoved { current: Box::new(current.clone()) });
        }
        self.require_not_moving(current).await?;
        if HeadAnnex::decode(&current.annex).and_then(|annex| annex.selected_control(ControlKind::Resume)).is_some() {
            return Err(crate::scoped_head::resume_refusal());
        }
        Ok(())
    }

    /// Ordinary seals may reprepare over an annex-only change on the same logical head.
    async fn refresh_seal_predecessor(
        &self, previous: HeadObservation, current: Box<Versioned<Head>>,
    ) -> ReadResult<HeadObservation> {
        let found = |head: &Versioned<Head>| change_step::Found {
            version: head.version.0, same_pool: head.owner == previous.head.owner,
            annex_only: head.differs_only_by_annex(&previous.head),
        };
        if !change_step::annex_moved(previous.head.version.0, found(&*current)) {
            return Err(Refusal::HeadMoved { current });
        }
        let observed = self.observe_head().await?;
        if !change_step::prepares_again(
            current.version.0, previous.last_seal.0, observed.last_seal.0, found(&observed.head),
        ) {
            return Err(Refusal::HeadMoved { current: Box::new(observed.into_head()) });
        }
        Ok(observed)
    }

    /// Reopens selected custody evidence before a checked End releases keys or serves its successor.
    pub async fn require_end_envelope(&self, head: &Versioned<Head>) -> ReadResult<()> {
        if crate::lost_end::LostEnd::is_lost(&head.value) {
            self.lost_segment(head).await?;
        } else if self.scoped_heads().is_some() {
            self.terminal_evidence(head).await?;
        }
        Ok(())
    }

    /// What the End of `head` was decided on.
    pub async fn terminal_evidence(&self, head: &Versioned<Head>) -> ReadResult<Bytes> {
        self.scoped_heads().ok_or(Refusal::InvalidBasis)?.terminal_evidence(&self.db, &head.annex).await
    }

    /// Stores evidence of this database before a write that names it ([`ScopedHeadRegisters::keep_evidence`]).
    pub async fn keep_evidence(&self, kind: EvidenceKind, body: Bytes) -> WriteResult<EvidenceDigest> {
        self.scoped_heads().ok_or(Refusal::InvalidBasis)?.keep_evidence(&self.db, kind, body).await
    }

    /// The evidence of this database that a head or a record names.
    pub async fn evidence(&self, kind: EvidenceKind, digest: EvidenceDigest) -> ReadResult<Bytes> {
        self.scoped_heads().ok_or(Refusal::InvalidBasis)?.evidence(&self.db, kind, digest).await
    }

    /// Occupies the head slot of a database that was reserved and never born.
    pub async fn retire_unborn(&self, order: RetireUnborn) -> WriteResult<RetireUnbornOutcome> {
        if !order.child.same_database(&self.db) { return Err(Refusal::NotInScope.into()); }
        self.scoped_heads().ok_or(Refusal::InvalidBasis)?.retire_unborn(order).await
    }

    /// The receipt in the head slot of this database, if it was retired before its birth.
    pub async fn unborn_receipt(&self) -> ReadResult<Option<UnbornFenceReceipt>> {
        self.scoped_heads().ok_or(Refusal::InvalidBasis)?.unborn_receipt(&self.db).await
    }

    /// The segment whose loss ended this log, as the evidence that the End selected names it. `None` for any
    /// other head, and for a log with no scoped register, whose End has no evidence.
    pub async fn lost_segment(&self, head: &Versioned<Head>) -> ReadResult<Option<SegmentRef>> {
        Ok(self.loss_record(head).await?.map(|(_, segment)| segment))
    }

    /// `lost`, the declared loss of `head`, with the position its successor starts at. An End without a root does not
    /// show it: it stands at the end of a segment whose records no image holds.
    pub async fn surviving(&self, head: &Versioned<Head>, lost: crate::lost_end::LostEnd) -> Result<crate::lost_end::LostEnd> {
        if head.value.unrooted_segment().is_none() { return Ok(lost); }
        Ok(lost.surviving_at(self.loss_survivor(head).await.map_err(crate::log_error)?))
    }

    /// Where the successor of the loss that ended this log starts, as the loss recorded it.
    pub(crate) async fn loss_survivor(&self, head: &Versioned<Head>) -> ReadResult<Option<crate::lost_end::Survivor>> {
        Ok(self.loss_record(head).await?.map(|(record, _)| record.survivor()))
    }

    async fn loss_record(&self, head: &Versioned<Head>) -> ReadResult<Option<(crate::lost_end::LossRecord, SegmentRef)>> {
        let Head::Ended { cut, cause: EndCause::Lost { durable, certificate } } = &head.value else { return Ok(None); };
        if self.scoped_heads().is_none() { return Ok(None); }
        let record = self.terminal_evidence(head).await?;
        let record: crate::lost_end::LossRecord = serde_json::from_slice(&record).map_err(|_| Refusal::Corrupted)?;
        let segment = record.checked_segment(&self.db, head.version, cut.through, durable, certificate, self.verifier.as_ref())?;
        Ok(Some((record, segment)))
    }

    pub async fn read_annex(&self, observed: &Versioned<Head>) -> ReadResult<HeadAnnex> {
        HeadAnnex::decode(&observed.annex).ok_or(Refusal::Corrupted)
    }

    /// The annex of `head`, to be changed and sent back over the same head.
    pub(crate) async fn open_annex(&self, head: Versioned<Head>) -> ReadResult<Staged<Versioned<Head>, HeadAnnex>> {
        let annex = self.read_annex(&head).await?;
        Ok(Staged::read(head, annex))
    }

    /// The one path every annex change takes: `annex`, opened by [`Self::open_annex`] and changed, is compare-and-set at the
    /// version of the head that it was opened from, so no caller chooses the version. A moving head is refused first, and the
    /// scoped register gates a resuming head, so no caller encodes an annex or chooses those checks itself.
    pub(crate) async fn update_annex(&self, annex: Staged<Versioned<Head>, HeadAnnex>) -> WriteResult<Versioned<Head>> {
        let (head, annex) = annex.into_parts();
        self.require_not_moving(&head).await?;
        self.heads().set_annex(&self.db, head.version, annex.encode()?).await
    }

    /// One send of an annex change that its sender prepares again over each head it finds. `None`: another write moved
    /// the head, or the outcome is unknown, so the sender reads the head again and stops if it already holds the change.
    /// `sends` remembers an unknown one: the sender answers its own end through [`SealSends::conclude`], because a
    /// refusal read after it does not prove that the change never landed (Logkeeper SPEC §9.4).
    pub(crate) async fn resend_annex(
        &self, sends: &mut SealSends, annex: Staged<Versioned<Head>, HeadAnnex>,
    ) -> WriteResult<Option<Versioned<Head>>> {
        match sends.send(self.update_annex(annex)).await {
            Ok(Ok(kept)) => Ok(Some(kept)),
            Ok(Err(Refusal::HeadMoved { .. }))
            | Err(WriteError::Definite(Refusal::HeadMoved { .. }) | WriteError::Unknown(_)) => Ok(None),
            Ok(Err(refusal)) | Err(WriteError::Definite(refusal)) => Err(refusal.into()),
        }
    }

    /// The standing that the head selects, or the one that its pending Resume carries.
    pub async fn control_annex(&self, observed: &Versioned<Head>) -> ReadResult<Bytes> {
        let annex = HeadAnnex::decode(&observed.annex).ok_or(Refusal::Corrupted)?;
        let resuming = annex.selected_control(ControlKind::Resume).is_some();
        annex.control_body(if resuming { ControlKind::Resume } else { ControlKind::Standing })
    }

    /// Whether the open head carries a quarantine mark. Any other head has no segment to roll.
    pub async fn quarantined(&self) -> ReadResult<bool> {
        let head = self.observe_head().await?.into_head();
        if !matches!(&head.value, Head::Open { .. }) {
            return Ok(false);
        }
        self.require_not_moving(&head).await?;
        crate::head_annex::quarantined(&self.control_annex(&head).await?).ok_or(Refusal::Corrupted)
    }

    /// The fence of the suspension that stands on `head`, which is neither moving nor ended.
    pub async fn suspension_fence(&self, head: &Versioned<Head>) -> ReadResult<Option<rtdb_value::coord::SuspensionFence>> {
        crate::head_annex::suspension_fence(&self.control_annex(head).await?).ok_or(Refusal::Corrupted)
    }

    /// Marks a namespace in its ledger's head before appending its first lineage stamp.
    pub async fn mark_lineage_stamp(&self, writer_epoch: WriterEpoch, namespace: Digest32) -> WriteResult<()> {
        let mut sends = SealSends::default();
        let marked = self.mark_lineage_stamp_over(&mut sends, writer_epoch, namespace).await;
        marked.map_err(|error| sends.conclude(error))
    }

    async fn mark_lineage_stamp_over(
        &self, sends: &mut SealSends, writer_epoch: WriterEpoch, namespace: Digest32,
    ) -> WriteResult<()> {
        for _ in 0..MAX_ANNEX_RETRY {
            if self.try_mark_lineage_stamp_once(sends, writer_epoch, namespace).await? { return Ok(()); }
        }
        Err(Refusal::Busy.into())
    }

    async fn try_mark_lineage_stamp_once(
        &self, sends: &mut SealSends, writer_epoch: WriterEpoch, namespace: Digest32,
    ) -> WriteResult<bool> {
        let observed = self.observe_head().await?;
        self.require_not_moving(&observed.head).await?;
        let takes = end_step::takes(end_step::Write::Stamp, state(&observed.head.value));
        if observed.writer_epoch != writer_epoch || !crate::scope_step::lineage_stamp_admitted(observed.writer_epoch == writer_epoch, takes) {
            return Err(Refusal::HeadMoved { current: Box::new(observed.into_head()) }.into());
        }
        {
            let mut annex = self.open_annex(observed.into_head()).await?;
            if !annex.value_mut().stamp_lineage(namespace)? { return Ok(true); }
            if let Some(kept) = self.resend_annex(sends, annex).await? {
                if !self.read_annex(&kept).await?.lineage_stamps.contains(&namespace) {
                    return Err(Refusal::Corrupted.into());
                }
                return Ok(true);
            }
            Ok(false)
        }
    }

    /// Atomically updates the opaque control-plane section in `observed`'s head annex, keeping the
    /// writer epoch and all other annex sections intact (Pass C §3.1, T5).
    pub async fn compare_control_annex(
        &self, observed: Versioned<Head>, control: Bytes,
    ) -> WriteResult<Versioned<Head>> {
        self.check_head(&observed.value)?;
        let mut open = self.open_annex(observed).await?;
        open.value_mut().control = Control::standing(control);
        self.update_annex(open).await
    }

    async fn birth_feed_key(&self) -> WriteResult<FeedKey> {
        let Some(lookup) = self.scoped_heads().and_then(|registers| registers.feed_keys()) else {
            return Ok(FeedKey::for_log(log_address::log_id(self.db.db)));
        };
        let key = lookup.feed_key(&self.db).await.map_err(crate::scoped_head::read_error)?;
        FeedKey::new(key).ok_or_else(|| Refusal::InvalidBasis.into())
    }

    /// Creates a database on the birth root that `root` refers to. The caller stored the root object first. A birth stands at
    /// position zero of its own log, and Logkeeper keeps the digest of `root` alone.
    pub async fn create(&self, root: Bytes) -> WriteResult<Versioned<Head>> {
        self.create_with_deadlines(root, RowDeadlineRoots::default()).await
    }

    /// Creates a database that inherits deadlines or a standing: a fork child, an import, or the successor of a loss. Its slot
    /// roots, its standing and its birth become visible in the same create-only head put.
    pub async fn create_with_deadlines(
        &self, root: Bytes, annex: impl Into<crate::scoped_head::BirthAnnex>,
    ) -> WriteResult<Versioned<Head>> {
        let annex = annex.into();
        let feed_key = self.birth_feed_key().await?;
        self.create_with_feed_key(root, annex, feed_key).await
    }

    /// Creates a reserved fork with the immutable feed key admitted by PrepareFork.
    pub async fn create_with_feed_key(
        &self, root: Bytes, annex: impl Into<crate::scoped_head::BirthAnnex>, feed_key: FeedKey,
    ) -> WriteResult<Versioned<Head>> {
        let crate::scoped_head::BirthAnnex { row_deadlines, standing } = annex.into();
        let annex = HeadAnnex { row_deadlines, control: Control::standing(standing), ..HeadAnnex::default() }.encode()?;
        self.heads().birth(&self.db, Birth { annex, opaque_root_digest: root_digest(&root), feed_key }).await
    }

    /// A suspended park may carry a writer seal instead of the fence.
    /// Only a verified fence at that same position and chain can supply its read bound.
    pub async fn sealed_read_basis<'a>(
        &self, segment: &SegmentRef, checkpoint: &'a Checkpoint,
    ) -> ReadResult<std::borrow::Cow<'a, Checkpoint>> {
        use std::borrow::Cow;
        match &checkpoint.evidence {
            CheckpointEvidence::Sealed { .. } => Ok(Cow::Borrowed(checkpoint)),
            CheckpointEvidence::Committed { genesis, batch_seal } => {
                if *genesis != segment.genesis.header() { return Err(Refusal::InvalidBasis); }
                self.verifier.now().replication().refuse_other(&genesis.members)?;
                checkpoint.verify_evidence(self.verifier.as_ref()).map_err(|_| Refusal::InvalidBasis)?;
                let fence = self.checked_quorum_fence(segment).await?;
                let stands = fence.as_ref().map(|(_, end, chain)| (end.0, *chain == checkpoint.chain));
                match (end_step::fenced(stands, checkpoint.through.0), fence) {
                    (end_step::Fenced::AsSealed, Some((certificate, end, chain))) => Ok(Cow::Owned(Checkpoint::sealed(
                        segment, end, chain, checkpoint.opaque_root_digest, certificate, Some(*batch_seal),
                    ))),
                    (end_step::Fenced::Unknown, _) => Err(Refusal::NotFenced),
                    (end_step::Fenced::Elsewhere | end_step::Fenced::AsSealed, _) => Err(Refusal::InvalidBasis),
                }
            }
        }
    }

    /// The seal of `segment` that `named`, a checkpoint of its own, reads under. A fence certificate alone proves an end some
    /// quorum reached, and only the installed chain says which end the segment has.
    pub async fn named_read_basis(
        &self, segment: &SegmentRef, named: &NamedCheckpoint, root: &ProvenRoot,
        unheld: &dyn logkeeper_contract::UnheldSource,
    ) -> ReadResult<NamedCheckpoint> {
        match self.sealed_read_basis(segment, named.checkpoint()).await? {
            std::borrow::Cow::Borrowed(_) => Ok(named.clone()),
            std::borrow::Cow::Owned(sealed) => self.name_checkpoint_past(&sealed, root, unheld).await,
        }
    }

    /// Observes `segment`'s wrapping key `K_S` retirement state in the key home inside `db`'s
    /// storage domain (pool-independent across live moves, R88; never unwraps `K_S` or renews any
    /// key lease).
    ///
    /// Separates live, missing (`Absent`), unsettled one-region partial tombstones (`Unsettled`),
    /// inaccessible (retry/busy, conflict, outage, denied, corrupt/diverged, invalid/cross-domain),
    /// and positively regionally retired (`Tombstoned`) keys. Only [`SegmentKeyState::Tombstoned`]
    /// is positive retirement evidence.
    pub async fn segment_key_state(&self, db: &DbRef, segment: SegmentId) -> SegmentKeyState {
        self.log_key_state(&log_address::log_ref(db), segment).await
    }

    /// [`Self::segment_key_state`] by the log that evidence of Logkeeper names.
    async fn log_key_state(&self, log: &LogRef, segment: SegmentId) -> SegmentKeyState {
        if !log.same_log(&self.log_ref()) {
            return SegmentKeyState::Inaccessible(Refusal::InvalidBasis);
        }
        observe_key_state(self.segment_keys.as_ref(), &log.owner.scope, log.log, segment).await
    }

    /// The key of `segment`, if it is gone for good: both regions hold its permanent tombstone. A state that can't be read is
    /// neither a yes nor a no, so it is an error that a later read can end.
    pub(crate) async fn gone_key(&self, log: &LogRef, segment: SegmentId) -> Result<Option<GoneKey>> {
        let key = self.log_key_state(log, segment).await;
        match key_step::gone(key.told(), segment.0) {
            key_step::Gone::Yes(gone) => Ok(Some(gone)),
            key_step::Gone::NotYet => Ok(None),
            key_step::Gone::Unread => Err(crate::log_error(key.refusal().unwrap_or(Refusal::Unreachable))),
        }
    }

    /// Sample the exact key after the description attempt, including silence.
    /// A missing description leaves the older prefix to the retirement journal.
    pub(crate) async fn retirement_after_description(
        &self, log: &LogRef, id: SegmentId, description: ReadResult<Option<SegmentRef>>,
    ) -> ReadResult<SegmentRetirementProbe> {
        let told = match &description {
            Ok(Some(segment)) => key_step::Description::Segment {
                consistent: segment.consistent(),
                asked: segment.id == id,
                same_database: segment.log_ref().same_log(log),
                bound: segment.genesis.verify_kept_writer_binding(self.verifier.as_ref()),
            },
            Ok(None) | Err(Refusal::NotFound | Refusal::Punctured | Refusal::Lapsed | Refusal::Unreachable | Refusal::Busy) =>
                key_step::Description::Nothing,
            Err(_) => key_step::Description::Fault,
        };
        self.probe_described_key(log, id, told, description).await
    }

    async fn probe_described_key(
        &self, log: &LogRef, id: SegmentId, told: key_step::Description, description: ReadResult<Option<SegmentRef>>,
    ) -> ReadResult<SegmentRetirementProbe> {
        let (opened, keeper) = match (key_step::described(told), description) {
            (key_step::Described::Foreign, _) => return Err(Refusal::Corrupted),
            (key_step::Described::Opened | key_step::Described::Nothing, Ok(opened)) => (opened, None),
            (key_step::Described::Nothing, Err(error)) => (None, Some(error)),
            (key_step::Described::Opened | key_step::Described::Refused, Err(error)) => return Err(error),
            (key_step::Described::Refused, Ok(_)) => return Err(Refusal::Corrupted),
        };
        let key = self.log_key_state(log, id).await;
        Ok(SegmentRetirementProbe::observed(key, opened, keeper))
    }

    /// Returns None only when the link does not name a segment.
    pub async fn probe_predecessor_retirement(
        &self, above: &SegmentRef,
    ) -> ReadResult<Option<SegmentRetirementProbe>> {
        let logkeeper_contract::Predecessor::Segment { id, .. } = &above.genesis.predecessor else {
            return Ok(None);
        };
        if !above.consistent() || !self.owns(above) {
            return Err(Refusal::InvalidBasis);
        }
        let description = self.segments().predecessor(above).await;
        self.retirement_after_description(above.log_ref(), *id, description).await.map(Some)
    }

    /// The segment with `header`, ended at `through`, when all it holds is the record of the newest restore that the public head
    /// shows. The head keeps that restore's evidence and the whole genesis in it, so this segment can be dropped when none of
    /// its keepers answers any more.
    pub async fn restore_segment(
        &self, header: &logkeeper_contract::SegmentHeader, through: Lsn,
    ) -> ReadResult<Option<SegmentRef>> {
        if !boundary_step::restore_only(header.base.0, through.0, self.scoped_heads().is_some()) { return Ok(None); }
        let last = self.observe_head().await?.last_restore(&self.db).map_err(crate::refusal::unread_evidence)?;
        let Some(last) = last.filter(|last| last.marker_position() == through) else { return Ok(None) };
        Ok((last.sealed.genesis.header() == *header).then(|| SegmentRef::new(last.sealed.genesis)))
    }

    /// A sealed read can race a delete after the first Live observation.
    /// A read refusal alone never settles a regional disposal obligation.
    pub async fn probe_parked_retirement(
        &self, checkpoint: &Checkpoint, root: Option<&ProvenRoot>,
    ) -> ReadResult<Option<SegmentRetirementProbe>> {
        self.probe_parked_retirement_past(checkpoint, root, &[]).await
    }

    /// Probe a park below missing intermediate segments with the same evidence as the drop.
    ///
    /// `root` is the root of `checkpoint`, read back, and `None` where its object is gone. That never names a checkpoint: a
    /// segment whose key is live then stays undropped.
    pub async fn probe_parked_retirement_past(
        &self, checkpoint: &Checkpoint, root: Option<&ProvenRoot>, unheld: &dyn logkeeper_contract::UnheldSource,
    ) -> ReadResult<Option<SegmentRetirementProbe>> {
        let genesis = checkpoint.genesis();
        if !genesis.log_ref.same_log(&self.log_ref()) {
            return Ok(None);
        }
        self.verifier.now().replication().refuse_other(&genesis.members)?;
        checkpoint.verify_evidence(self.verifier.as_ref()).map_err(|_| Refusal::InvalidBasis)?;
        let id = genesis.id();
        if let Some(segment) = self.restore_segment(genesis, checkpoint.through).await? {
            return self.retirement_after_description(&genesis.log_ref, id, Ok(Some(segment))).await.map(Some);
        }
        let description = self.segments().genesis(&genesis.log_ref, id, &genesis.members).await.map(Some);
        let probe = self.retirement_after_description(&genesis.log_ref, id, description).await?;
        let Some(root) = root else { return Ok(Some(probe)) };
        let SegmentRetirementProbe::Undropped { segment, key: SegmentKeyState::Live } = probe else {
            return Ok(Some(probe));
        };
        let SealedProbe::Read(missing) = self.probe_sealed_segment(&segment, checkpoint, root, unheld).await? else {
            return Ok(Some(SegmentRetirementProbe::Undropped { segment, key: SegmentKeyState::Live }));
        };
        // Even a successful payload can come from a cached lease. A trim
        // or empty page need not touch the key at all.
        let latest = self.log_key_state(&genesis.log_ref, id).await;
        if key_step::undecided(missing.is_some(), latest.told()) {
            return Err(SegmentRetirementProbe::unresolved_refusal(&latest, missing.as_ref()));
        }
        Ok(Some(SegmentRetirementProbe::observed(latest, Some(segment), None)))
    }

    async fn probe_sealed_segment(
        &self, segment: &SegmentRef, checkpoint: &Checkpoint, root: &ProvenRoot, unheld: &dyn logkeeper_contract::UnheldSource,
    ) -> ReadResult<SealedProbe> {
        let sealed = self.sealed_read_basis(segment, checkpoint).await?;
        let sealed = match self.name_checkpoint_past(&sealed, root, unheld).await {
            Ok(sealed) => sealed,
            Err(Refusal::NotFound | Refusal::Punctured | Refusal::Lapsed) => {
                return Ok(SealedProbe::Deferred);
            }
            Err(error) => return Err(error),
        };
        let missing = match self.segments().read_sealed(segment, &sealed, segment.genesis.base, 1).await {
            Ok(_) | Err(Refusal::Lapsed) => None,
            Err(Refusal::Trimmed { base }) => {
                trimmed_release(segment.genesis.base, base)?;
                None
            }
            Err(reason @ (Refusal::Punctured | Refusal::NotFound)) => Some(reason),
            Err(error) => return Err(error),
        };
        Ok(SealedProbe::Read(missing))
    }

    /// The writer's seal of the batch holding `at`, with its segment's genesis, classified by authentic keeper and
    /// key-home evidence (`Held`, `Uncommitted`, `Released`, or explicit `Lost`). Transient keeper or key-home
    /// outages always return `Err`, never silent absence.
    pub async fn seal_holding(&self, at: Lsn) -> ReadResult<HistoryRead<(SegmentGenesis, BatchSeal)>> {
        let (segment, end) = match self.segment_holding(at).await? {
            HistoryHolding::Segment { segment, end } => (segment, end),
            HistoryHolding::Released(release) => return Ok(HistoryRead::Released(release)),
            HistoryHolding::Lost(loss) => return Ok(HistoryRead::Lost(loss)),
        };
        match self.segments().seal_holding(&segment, at).await {
            Ok(seal) => Ok(HistoryRead::Held((segment.genesis, seal))),
            Err(refusal) => self.classify_segment_read_refusal(&segment, at, end, refusal).await,
        }
    }

    /// Same as [`Self::seal_holding`], evaluated against the checked `observed` head without collapsing outages
    /// (`Unreachable`) or explicit loss (`NotFound` / uncovered `Punctured`) into release.
    pub async fn seal_holding_from(&self, observed: &HeadObservation, at: Lsn) -> ReadResult<HistoryRead<(SegmentGenesis, BatchSeal)>> {
        observed.require_source(&self.db, self.scoped_heads().map(Arc::as_ref))?;
        let (segment, end) = match self.segment_holding_from(&observed.head.value, at).await? {
            HistoryHolding::Segment { segment, end } => (segment, end),
            HistoryHolding::Released(release) => return Ok(HistoryRead::Released(release)),
            HistoryHolding::Lost(loss) => return Ok(HistoryRead::Lost(loss)),
        };
        match observed.read_seal(self.segments().as_ref(), &segment, at).await {
            Ok(seal) => Ok(HistoryRead::Held((segment.genesis, seal))),
            Err(refusal) => self.classify_segment_read_refusal(&segment, at, end, refusal).await,
        }
    }

    /// Reads the writer's seal of the batch holding `at` on a known `segment`, classifying keeper refusals into
    /// authentic release, uncommitted position, explicit typed loss, or fail-closed error.
    pub async fn seal_holding_on(
        &self, segment: &SegmentRef, at: Lsn, segment_end: Option<Lsn>,
    ) -> ReadResult<HistoryRead<BatchSeal>> {
        match self.segments().seal_holding(segment, at).await {
            Ok(seal) => Ok(HistoryRead::Held(seal)),
            Err(refusal) => self.classify_segment_read_refusal(segment, at, segment_end, refusal).await,
        }
    }

    /// Describes the segment named by a parked/ended `checkpoint`, preserving authentic release (`Dropped` for a
    /// decided `Punctured`, or a `Trimmed` floor) vs explicit typed loss (`QuorumMissing`, `Lapsed`) and propagating
    /// outages, denials, and a pending retirement (`Unreachable`) fail-closed.
    pub async fn checkpoint_genesis(
        &self, checkpoint: &Checkpoint, at: Lsn,
    ) -> ReadResult<HistoryRead<SegmentRef>> {
        let header = checkpoint.genesis();
        if !header.log_ref.same_log(&self.log_ref()) {
            return Err(Refusal::InvalidBasis);
        }
        match self.segments().genesis(&header.log_ref, header.id(), &header.members).await {
            Ok(segment) => Ok(HistoryRead::Held(segment)),
            Err(refusal) => gone_segment(refusal, (header.id(), header.base, checkpoint.through), at, true, || Ok(None))
                .map(TombstonedExtent::into_history_read),
        }
    }

    /// Steps one `Predecessor::Segment` link from `current`, classifying keeper and key-home
    /// evidence into a held predecessor segment, authentic release (`BeforeChain`, `Trimmed`, or
    /// regionally tombstoned `Dropped`), explicit typed loss, or fail-closed refusal.
    ///
    /// Never guesses release on `Ok(None)` when `current.genesis.predecessor` is
    /// `Predecessor::Segment`, and observes `K_S` domain-scoped across moved pools.
    pub async fn predecessor_evidence(&self, current: &SegmentRef) -> ReadResult<HistoryHolding> {
        let logkeeper_contract::Predecessor::Segment { id, base, end, .. } = &current.genesis.predecessor else {
            return Ok(HistoryHolding::Released(HistoryRelease::BeforeChain {
                through: current.genesis.predecessor_end(),
            }));
        };
        match self.segments().predecessor(current).await {
            Ok(Some(older)) => Ok(HistoryHolding::Segment { segment: older, end: Some(*end) }),
            Ok(None) => Err(Refusal::Unreachable),
            Err(refusal) => {
                // An empty segment ends before its base. The loss of a lapsed one then names its end.
                let at = if matches!(refusal, Refusal::Lapsed) { (*base).min(*end) } else { *base };
                gone_segment(refusal, (*id, *base, *end), at, self.owns(current),
                    || logkeeper_contract::puncture_coverage(current, *end)).map(TombstonedExtent::into_history_holding)
            }
        }
    }

    /// Classifies a keeper read/seal refusal on a located `segment` into authentic release, uncommitted position,
    /// explicit typed loss, or a fail-closed error (`Unreachable`, `Busy`, `Corrupted`, `Punctured` on active segment, etc.).
    pub async fn classify_segment_read_refusal<T>(
        &self, segment: &SegmentRef, at: Lsn, segment_end: Option<Lsn>, refusal: Refusal,
    ) -> ReadResult<HistoryRead<T>> {
        classify_read_refusal(self.segments().as_ref(), segment, at, segment_end, refusal).await
    }

    /// Reads the latest batch seal in the open segment selected by `observed`.
    pub async fn latest_seal_from(&self, observed: &HeadObservation) -> ReadResult<Option<BatchSeal>> {
        observed.require_source(&self.db, self.scoped_heads().map(Arc::as_ref))?;
        check_head_identity(&self.log_ref(), &observed.head.value)?;
        let Some(segment) = observed.head.value.segment() else { return Ok(None) };
        observed.with_seal_read(self.segments().latest_seal(&segment)).await
    }

    /// Classifies what the current head's predecessor chain holds for `at`, including below the replay tail.
    pub async fn segment_holding(&self, at: Lsn) -> ReadResult<HistoryHolding> {
        self.segment_holding_from(&self.head().await?.value, at).await
    }

    async fn initial_held_segment(&self, head: &Head) -> ReadResult<Option<SegmentRef>> {
        check_head_identity(&self.log_ref(), head)?;
        match head {
            Head::Open { genesis, .. } => Ok(Some(SegmentRef::new(genesis.clone()))),
            Head::Ended { cause: EndCause::Closed { last: Some(last), .. }, .. } => Ok(Some(SegmentRef::new((**last).clone()))),
            parked => {
                let Some(checkpoint) = parked.checkpoint() else { return Ok(None) };
                let header = checkpoint.genesis();
                match self.segments().genesis(&header.log_ref, header.id(), &header.members).await {
                    Ok(segment) => Ok(Some(segment)),
                    Err(refusal) if terminal_segments::undescribed(&refusal) => Ok(None),
                    Err(refusal) => Err(refusal),
                }
            }
        }
    }

    async fn read_checkpoint_genesis(&self, checkpoint: &Checkpoint) -> ReadResult<Option<SegmentRef>> {
        let header = checkpoint.genesis();
        match self.segments().genesis(&header.log_ref, header.id(), &header.members).await {
            Ok(older) => Ok(Some(older)),
            Err(refusal) if terminal_segments::undescribed(&refusal) => Ok(None),
            Err(refusal) => Err(refusal),
        }
    }

    async fn step_held_predecessor(&self, segment: &SegmentRef) -> ReadResult<Option<SegmentRef>> {
        match &segment.genesis.predecessor {
            logkeeper_contract::Predecessor::Segment { .. } => match self.segments().predecessor(segment).await {
                Ok(older) => Ok(older),
                Err(refusal) if terminal_segments::undescribed(&refusal) => Ok(None),
                Err(refusal) => Err(refusal),
            },
            logkeeper_contract::Predecessor::Checkpoint(checkpoint) => self.read_checkpoint_genesis(checkpoint).await,
            _ => Ok(None),
        }
    }

    fn has_held_predecessor(&self, segment: &SegmentRef) -> bool {
        match &segment.genesis.predecessor {
            logkeeper_contract::Predecessor::Segment { .. } => true,
            logkeeper_contract::Predecessor::Checkpoint(checkpoint) => checkpoint.log_ref.same_log(&self.log_ref()),
            _ => false,
        }
    }

    /// What holds `at` below the checked `head`. A position before the log's own first segment is judged by that segment.
    pub async fn held_segment(&self, head: &Head, at: Lsn) -> ReadResult<HeldSegment> {
        let Some(mut segment) = self.initial_held_segment(head).await? else { return Ok(HeldSegment::Undescribed) };
        let mut went_down = false;
        while crate::scope_step::walk_descends(at.0, segment.genesis.base.0, self.has_held_predecessor(&segment)) {
            let Some(older) = self.step_held_predecessor(&segment).await? else { return Ok(HeldSegment::Undescribed) };
            segment = older;
            went_down = true;
        }
        Ok(match walk_step::standing(matches!(head, Head::Open { .. }), went_down) {
            walk_step::Standing::Open => HeldSegment::Open,
            walk_step::Standing::Sealed => HeldSegment::Sealed,
        })
    }

    async fn step_segment_at_base(&self, segment: &SegmentRef, base: Lsn) -> ReadResult<Option<SegmentRef>> {
        match self.segments().predecessor(segment).await {
            Ok(older) => Ok(older),
            Err(Refusal::Trimmed { base: trim_base }) => { trimmed_release(base, trim_base)?; Ok(None) }
            Err(Refusal::NotFound | Refusal::Punctured | Refusal::Lapsed) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// Reopens one exact segment, including empty predecessors that share their successor's base.
    pub async fn segment_at_base(&self, id: SegmentId, base: Lsn) -> ReadResult<Option<SegmentRef>> {
        let mut current = match self.segment_holding(base).await? {
            HistoryHolding::Segment { segment, .. } => Some(segment),
            HistoryHolding::Released(_) | HistoryHolding::Lost(_) => None,
        };
        while let Some(segment) = current {
            match walk_step::look(base.0, segment.genesis.base.0, segment.id == id) {
                walk_step::Look::Found => return Ok(Some(segment)),
                walk_step::Look::Past => break,
                walk_step::Look::Below => current = self.step_segment_at_base(&segment, base).await?,
            }
        }
        Ok(None)
    }

    /// Classifies what `head`'s predecessor chain holds for `at` using authentic keeper and key-home evidence.
    pub async fn segment_holding_from(&self, head: &Head, at: Lsn) -> ReadResult<HistoryHolding> {
        resolve_history_holding(self.segments().as_ref(), &self.log_ref(), head, at).await
    }

    /// Checks a head of this database as read ([`Head::check_basis`]), including
    /// the retained predecessor of an open or final segment, even on a first read.
    /// The root behind a sealed head is not read: the head names it by digest ([`ProvenRoot`]).
    pub fn check_head(&self, head: &Head) -> ReadResult<()> {
        check_head_identity(&self.log_ref(), head)?;
        let verifier = self.verifier.as_ref();
        let genesis = match head {
            Head::Open { genesis, .. } => Some(genesis),
            Head::Ended { cause: EndCause::Closed { last: Some(last), .. }, .. } => Some(last.as_ref()),
            _ => None,
        };
        if let Some(genesis) = genesis {
            verifier.now().replication().refuse_other(&genesis.members)?;
            genesis.verify_kept(verifier).map_err(|_| Refusal::Corrupted)?;
        }
        head.check_basis(&self.log_ref(), verifier)
    }
}

/// Use the same typed refusal for opening the inventory, paging, following and observing.
pub fn retirement_error(error: SegmentKeyObservationError) -> Anomaly {
    crate::log_error(Refusal::from(error))
}

pub(crate) fn segment_key_state_from_observation(
    observation: std::result::Result<SegmentKeyRetirement, SegmentKeyObservationError>,
) -> SegmentKeyState {
    let ok = match observation {
        Ok(ok) => ok,
        Err(error) => return SegmentKeyState::Inaccessible(Refusal::from(error)),
    };
    let kind = match ok {
        SegmentKeyRetirement::Retired => crate::scope_step::KeyObsKind::Retired,
        SegmentKeyRetirement::Present => crate::scope_step::KeyObsKind::Present,
        SegmentKeyRetirement::Absent => crate::scope_step::KeyObsKind::Absent,
        SegmentKeyRetirement::Unsettled => crate::scope_step::KeyObsKind::Unsettled,
    };
    match crate::scope_step::classify_key_observation(kind) {
        crate::scope_step::KeyStateTag::Tombstoned => SegmentKeyState::Tombstoned,
        crate::scope_step::KeyStateTag::Live => SegmentKeyState::Live,
        crate::scope_step::KeyStateTag::Missing => SegmentKeyState::Missing,
        crate::scope_step::KeyStateTag::Unsettled => SegmentKeyState::Unsettled,
    }
}

async fn observe_key_state(
    keys: &dyn SegmentKeys, scope: &ScopeId, log: LogId, segment: SegmentId,
) -> SegmentKeyState {
    segment_key_state_from_observation(keys.observe_retirement(scope, log, segment).await)
}

fn check_head_identity(log: &LogRef, head: &Head) -> ReadResult<()> {
    match head {
        Head::Open { genesis, segment, writer } if !database_scope_w31_step::hot_identity(
            genesis.log_ref.same_log(log), genesis.id().0, segment.0, genesis.writer == *writer,
        ) => Err(Refusal::InvalidBasis),
        Head::Ended { cause: EndCause::Closed { last: Some(last), .. }, .. }
            if !last.log_ref.same_log(log) => Err(Refusal::InvalidBasis),
        _ => Ok(()),
    }
}

async fn initial_history_segment(
    segments: &dyn SegmentReads, log: &LogRef, head: &Head, at: Lsn,
) -> ReadResult<std::result::Result<(SegmentRef, Option<Lsn>), HistoryHolding>> {
    check_head_identity(log, head)?;
    match head {
        Head::Open { genesis, .. } => Ok(Ok((SegmentRef::new(genesis.clone()), None))),
        Head::Ended { cut, cause: EndCause::Closed { last: Some(last), .. } } => {
            Ok(Ok((SegmentRef::new((**last).clone()), Some(cut.through))))
        }
        parked => {
            let Some(checkpoint) = parked.checkpoint() else {
                return Ok(Err(HistoryHolding::Released(HistoryRelease::BeforeChain { through: head.recorded() })));
            };
            let header = checkpoint.genesis();
            match segments.genesis(&header.log_ref, header.id(), &header.members).await {
                Ok(segment) => Ok(Ok((segment, Some(checkpoint.through)))),
                Err(refusal) => gone_segment(
                    refusal, (header.id(), header.base, checkpoint.through), at, header.log_ref.same_log(log), || Ok(None),
                ).map(|extent| Err(extent.into_history_holding())),
            }
        }
    }
}

pub(crate) async fn resolve_history_holding(
    segments: &dyn SegmentReads, log: &LogRef, head: &Head, at: Lsn,
) -> ReadResult<HistoryHolding> {
    let (mut segment, mut segment_end) = match initial_history_segment(segments, log, head, at).await? {
        Ok(start) => start,
        Err(holding) => return Ok(holding),
    };
    loop {
        let named = match &segment.genesis.predecessor {
            logkeeper_contract::Predecessor::Segment { id, base, end, .. } => Some((*id, *base, *end)),
            _ => None,
        };
        let below = match (walk_step::turn(at.0, segment.genesis.base.0, named.is_some()), named) {
            (walk_step::Turn::Here, _) => return Ok(HistoryHolding::Segment { segment, end: segment_end }),
            (walk_step::Turn::Below, Some(named)) => named,
            _ => return Ok(HistoryHolding::Released(HistoryRelease::BeforeChain { through: segment.genesis.predecessor_end() })),
        };
        match segments.predecessor(&segment).await {
            Ok(Some(older)) => { segment = older; segment_end = Some(below.2); }
            Ok(None) => return Err(Refusal::Unreachable),
            Err(refusal) => return gone_segment(
                refusal, below, at, segment.log_ref().same_log(log), || logkeeper_contract::puncture_coverage(&segment, at),
            ).map(TombstonedExtent::into_history_holding),
        }
    }
}

/// A key-home failure as the log's anomaly, through the one reading of it (`Refusal::from`): a retired or missing key
/// is never an outage.
fn segment_key_error_to_anomaly(error: logkeeper_contract::SegmentKeyError) -> Anomaly {
    crate::log_error(Refusal::from(error))
}

enum TombstonedExtent {
    Released(HistoryRelease),
    Lost(HistoryLoss),
}

impl TombstonedExtent {
    fn into_history_holding(self) -> HistoryHolding {
        match self {
            Self::Released(release) => HistoryHolding::Released(release),
            Self::Lost(loss) => HistoryHolding::Lost(loss),
        }
    }

    fn into_history_read<T>(self) -> HistoryRead<T> {
        match self {
            Self::Released(release) => HistoryRead::Released(release),
            Self::Lost(loss) => HistoryRead::Lost(loss),
        }
    }
}

/// What a `Trimmed { base }` refusal of a read at `at`, inside a fenced extent, establishes. Logkeeper's
/// `law::trimmed_read` reads every trim at the CutView floor `base - 1`, which is at most the segment's committed end:
/// below the floor (`at < base`) the position is released to the root that covered the trim. At or above it the
/// keepers would have trimmed past the fenced end that bounds `at`, which the trim law forbids: `Corrupted`.
fn trimmed_release(at: Lsn, base: Lsn) -> ReadResult<HistoryRelease> {
    match logkeeper_contract::trimmed_read(at.0, base.0) {
        logkeeper_contract::TrimmedRead::BelowFloor { through } => Ok(HistoryRelease::Trimmed { through: Lsn(through) }),
        logkeeper_contract::TrimmedRead::PastEnd { .. } => Err(Refusal::Corrupted),
    }
}

fn state(head: &Head) -> end_step::After {
    match head {
        Head::Open { .. } => end_step::After::Hot,
        Head::Sealed { .. } => end_step::After::Parked,
        Head::Ended { .. } => end_step::After::Ended,
    }
}

fn refusal_as_gone(refusal: &Refusal) -> Option<(history_step::Gone, Option<Lsn>)> {
    Some(match refusal {
        Refusal::Trimmed { base } => (history_step::Gone::Trimmed(base.0), Some(*base)),
        Refusal::Punctured => (history_step::Gone::Dropped, None),
        Refusal::Lapsed => (history_step::Gone::Lapsed, None),
        Refusal::NotFound => (history_step::Gone::Missing, None),
        _ => return None,
    })
}

fn gone_below_extent(below: history_step::Below, gone: history_step::Gone, id: SegmentId, at: Lsn) -> ReadResult<TombstonedExtent> {
    use history_step::{Below, Extent, Gone};
    let lost = |to, evidence| TombstonedExtent::Lost(HistoryLoss { from: at, to: Lsn(to), evidence });
    match (below, gone) {
        (Below::Trim, Gone::Trimmed(base)) => trimmed_release(at, Lsn(base)).map(TombstonedExtent::Released),
        (Below::Covered(through), _) => Ok(TombstonedExtent::Released(HistoryRelease::BeforeChain { through: Lsn(through) })),
        (Below::Extent(Extent::Released(through)), _) =>
            Ok(TombstonedExtent::Released(HistoryRelease::Dropped { segment: id, through: Lsn(through) })),
        (Below::Extent(Extent::Lost(to)), _) => Ok(lost(to, HistoryLossEvidence::Lapsed { segment: id })),
        (Below::Missing(to), _) => Ok(lost(to, HistoryLossEvidence::QuorumMissing { segment: id })),
        (Below::Foreign, _) => Err(Refusal::InvalidBasis),
        (Below::Trim | Below::Extent(Extent::Unsound), _) => Err(Refusal::Corrupted),
    }
}

/// What the refusal of a segment's keepers says of `at`. The segment `id` ends at `end`.
/// `covered` asks the segment above it for a checkpoint that covers the position.
fn gone_segment(
    refusal: Refusal, (id, base, end): (SegmentId, Lsn, Lsn), at: Lsn, same_database: bool,
    covered: impl FnOnce() -> ReadResult<Option<Lsn>>,
) -> ReadResult<TombstonedExtent> {
    use history_step::Gone;
    let Some((gone, _)) = refusal_as_gone(&refusal) else { return Err(refusal); };
    let covered = if crate::scope_step::gone_asks_coverage(
        matches!(gone, Gone::Dropped), matches!(gone, Gone::Lapsed), same_database,
    ) {
        covered()?.map(|through| through.0)
    } else {
        None
    };
    gone_below_extent(history_step::below(gone, same_database, covered, base.0, end.0, at.0), gone, id, at)
}

async fn ask_read_end_or_missing<T>(
    segments: &dyn SegmentReads, segment: &SegmentRef, at: Lsn,
) -> ReadResult<HistoryRead<T>> {
    let commit = match segments.query(segment).await {
        Ok(query) => Some(query.commit.0),
        Err(Refusal::NotFound) => None,
        Err(error) => return Err(error),
    };
    if history_step::beyond(at.0, commit) {
        Ok(HistoryRead::Uncommitted)
    } else {
        Ok(HistoryRead::Lost(HistoryLoss { from: at, to: at, evidence: HistoryLossEvidence::QuorumMissing { segment: segment.id } }))
    }
}

pub(crate) async fn classify_read_refusal<T>(
    segments: &dyn SegmentReads,
    segment: &SegmentRef,
    at: Lsn,
    segment_end: Option<Lsn>,
    refusal: Refusal,
) -> ReadResult<HistoryRead<T>> {
    if let Refusal::Uncommitted { commit } = refusal {
        // A low bound is a successful observation. A stronger cut calls for another read.
        if !boundary_step::uncommitted_at(commit.0, at.0) { return Err(Refusal::Corrupted); }
        let through = match segment_end {
            Some(end) => end,
            None => match segments.query(segment).await {
                Ok(query) if query.committed() => query.commit,
                Ok(_) | Err(Refusal::NotFound) => return Err(Refusal::Busy),
                Err(error) => return Err(error),
            },
        };
        return if history_step::beyond(at.0, Some(through.0)) {
            Ok(HistoryRead::Uncommitted)
        } else {
            Err(Refusal::Busy)
        };
    }
    let Some((gone, trim)) = refusal_as_gone(&refusal) else { return Err(refusal); };
    match (history_step::read_refused(gone, segment_end.map(|end| end.0), at.0), trim) {
        (history_step::Read::Uncommitted, _) => Ok(HistoryRead::Uncommitted),
        (history_step::Read::Trim, Some(base)) => trimmed_release(at, base).map(HistoryRead::Released),
        (history_step::Read::Extent(end), _) =>
            gone_segment(refusal, (segment.id, segment.genesis.base, Lsn(end)), at, true, || Ok(None))
                .map(TombstonedExtent::into_history_read),
        (history_step::Read::Lost(to), _) => Ok(HistoryRead::Lost(HistoryLoss {
            from: at, to: Lsn(to), evidence: HistoryLossEvidence::QuorumMissing { segment: segment.id },
        })),
        (history_step::Read::AskEnd, _) => ask_read_end_or_missing(segments, segment, at).await,
        (history_step::Read::Trim | history_step::Read::Refused, _) => Err(refusal),
    }
}

/// What one read-only quorum-fence round proved of a segment ([`DatabaseLog::quorum_fence`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QuorumFenced {
    /// A quorum of the segment's members is fenced, verified again where it was read: no position above `end` ever
    /// commits, and `chain` is the ciphertext chain at `end`.
    Certified { segment: SegmentId, end: Lsn, chain: Digest32 },
    /// Not proven either way. Never "the writer is live" and never a fence: the caller asks again later.
    Unknown,
}

fn with_settled(envelope: SealEnvelope, annex: Option<Bytes>) -> SealEnvelope {
    match annex {
        Some(annex) => envelope.with_annex(annex),
        None => envelope,
    }
}

/// The end and chain digest a fence recovered, once its certificate holds a quorum of replies signed by keeper
/// identities `verifier` admits. Refuses `rtdb/fence-certificate` otherwise: a park or a move on an end no quorum signed
/// could drop a record.
///
/// Fresh evidence: the caller asked for this fence a moment ago. The binding of the segment is kept evidence even so,
/// because the segment can be old. A fence that was carried or stored goes to `kept_fenced_end`.
pub fn fenced_end(verifier: &dyn EvidenceVerifier, segment: &SegmentRef, certificate: FenceCertificate) -> Result<(Lsn, Digest32)> {
    certified_end(verifier, segment, |segment| certificate.check(segment, verifier.now()))
}

/// [`fenced_end`] for a fence that a head or a genesis carries. Kept evidence.
pub(crate) fn kept_fenced_end(verifier: &dyn EvidenceVerifier, segment: &SegmentRef, carried: &FenceCertificate) -> Result<(Lsn, Digest32)> {
    certified_end(verifier, segment, |segment| carried.check_kept(segment, verifier))
}

/// The rule of both. `checked` judges the replies of the certificate.
fn certified_end(
    verifier: &dyn EvidenceVerifier, segment: &SegmentRef, checked: impl FnOnce(&SegmentRef) -> ReadResult<(Lsn, Digest32, bool)>,
) -> Result<(Lsn, Digest32)> {
    let refused = || Anomaly::from_code(crate::errors::FENCE_CERTIFICATE, "The fence's certificate does not hold a quorum of signed replies");
    crate::same_policy(verifier, segment.members())?;
    if !segment.genesis.well_formed_with_replication(verifier.now().replication())
        || !segment.genesis.verify_kept_writer_binding(verifier)
    {
        return Err(refused());
    }
    match checked(segment) {
        Ok((end, chain, true)) => Ok((end, chain)),
        Ok((_, _, false)) | Err(_) => Err(refused()),
    }
}

#[cfg(test)]
mod history_holding_tests {
    use super::*;
    use std::time::Duration;
    use logkeeper_contract::{NodeId, Record, SegmentKeys as _, Writer as _};
    use crate::{log_address::{cluster, group_id, log_id, scope_id}, memory::named};
    use logkeeper_testkit::{FaultLog, LogCall, MemoryLog};

    #[test]
    fn only_a_trim_advancing_past_the_fenced_position_releases_it() {
        assert!(matches!(trimmed_release(Lsn(7), Lsn(8)), Ok(HistoryRelease::Trimmed { through: Lsn(7) })));
        assert!(matches!(trimmed_release(Lsn(8), Lsn(8)), Err(Refusal::Corrupted)));
    }

    #[tokio::test]
    async fn a_tombstoned_predecessor_is_released_when_punctured_lost_when_lapsed_and_never_re_read_at_the_key_home() {
        let db = Uuid::from_u128(903);
        let world = MemoryLog::world(Duration::from_millis(50));
        let verifier = world.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).identities();
        let keys = world.lock().unwrap().segment_keys();
        let scope_p = named("test", "pool-p");
        let scope_q = named("test", "pool-q");
        let inner_p = MemoryLog::handle(
            &world, [1; 32], NodeId(1), cluster(&scope_p.cell), group_id(&scope_p.pool),
        );
        let inner_q = MemoryLog::handle(
            &world, [2; 32], NodeId(2), cluster(&scope_q.cell), group_id(&scope_q.pool),
        );
        let faults_q = Arc::new(FaultLog::new(inner_q));
        let log_p = PoolLog::over(
            rtdb_effects::system::monotonic(),
            Arc::new(inner_p), keys.clone(), verifier.clone(), CellLimits::TEST_DEFAULT, scope_p,
        ).database(db);
        let log_q = PoolLog::over(
            rtdb_effects::system::monotonic(),
            Arc::clone(&faults_q), keys.clone(), verifier, CellLimits::TEST_DEFAULT, scope_q,
        ).database(db);

        let cold = log_p.heads().birth(
            &log_p.db, Birth::empty(log_id(log_p.db.db), root_digest(b"root0")),
        ).await.unwrap();
        let Sealed::Hot { head: first, writer: w1 } = log_p.heads().seal(
            SealEnvelope::new(&log_p.log_ref(), cold.version, Next::Open { checkpoint: None, last_allowed: None }),
        ).await.unwrap() else { unreachable!() };
        let s1 = first.value.segment().unwrap();
        w1.send(Lsn(1), vec![Record::new(Bytes::from_static(b"r1"), [0; 32])])
            .unwrap().await.unwrap();
        // The keepers take the fence of another holder once the last word of this writer is a quiet window old.
        tokio::time::sleep(Duration::from_millis(100)).await;
        let Sealed::Hot { head: second, writer: _w2 } = log_q.heads().seal(
            SealEnvelope::new(&log_q.log_ref(), first.version, Next::Move { to: group_id(&log_q.db.pool) }),
        ).await.unwrap() else { unreachable!() };

        // The key home is live, yet a decided `Punctured` is a drop: RTDB does not ask it again.
        faults_q.inject(LogCall::Predecessor, WriteError::Definite(Refusal::Punctured));
        assert_eq!(
            log_q.segment_holding_from(&second.value, Lsn(1)).await,
            Ok(HistoryHolding::Released(HistoryRelease::Dropped { segment: s1.id, through: Lsn(1) }))
        );
        // A key retired at the key home does not turn a decided `Lapsed` into a drop either.
        keys.delete(&logkeeper_testkit::dead_key(&log_p.log_ref(), s1.id)).await.unwrap();
        faults_q.inject(LogCall::Predecessor, WriteError::Definite(Refusal::Lapsed));
        assert_eq!(
            resolve_history_holding(faults_q.as_ref(), &log_q.log_ref(), &second.value, Lsn(1)).await,
            Ok(HistoryHolding::Lost(HistoryLoss {
                from: Lsn(1),
                to: Lsn(1),
                evidence: HistoryLossEvidence::Lapsed { segment: s1.id },
            }))
        );
        // A pending retirement reaches RTDB as `Unreachable` and stays a retry, never a release or a loss.
        faults_q.inject(LogCall::Predecessor, WriteError::Definite(Refusal::Unreachable));
        assert_eq!(log_q.segment_holding_from(&second.value, Lsn(1)).await, Err(Refusal::Unreachable));

        let empty = second.value.segment().unwrap();
        let Sealed::Hot { head: third, .. } = log_q.heads().seal(
            SealEnvelope::new(&log_q.log_ref(), second.version, Next::Open { checkpoint: None, last_allowed: None }),
        ).await.unwrap() else { unreachable!() };
        assert_eq!(empty.genesis.base, Lsn(2));
        faults_q.inject(LogCall::Predecessor, WriteError::Definite(Refusal::Lapsed));
        assert_eq!(
            log_q.segment_holding_from(&third.value, Lsn(1)).await,
            Ok(HistoryHolding::Lost(HistoryLoss {
                from: Lsn(1), to: Lsn(1),
                evidence: HistoryLossEvidence::Lapsed { segment: empty.id },
            }))
        );
        faults_q.inject(LogCall::Predecessor, WriteError::Definite(Refusal::Punctured));
        assert_eq!(
            log_q.segment_holding_from(&third.value, Lsn(1)).await,
            Ok(HistoryHolding::Released(HistoryRelease::Dropped { segment: empty.id, through: Lsn(1) }))
        );
    }

    #[tokio::test]
    async fn live_segment_reachability_and_pre_barrier_retirement_bound_deletes_and_protect_reachable_keys() {
        use logkeeper_contract::{Key32, ListedSegmentKey};
        use logkeeper_testkit::MemorySegmentKeys;

        let db = Uuid::from_u128(904);
        let world = MemoryLog::world(Duration::from_millis(50));
        let verifier = world.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).identities();
        let keys = world.lock().unwrap().segment_keys();
        let scope_q = named("test", "pool-q");
        let (pool_p, pool_q) = (named("test", "pool-p").pool, scope_q.pool.clone());
        let dom = scope_q.pool.domain.clone();
        let inner = Arc::new(MemoryLog::handle(
            &world, [1; 32], NodeId(1), cluster(&scope_q.cell), group_id(&scope_q.pool),
        ));
        let db_log = PoolLog::over(rtdb_effects::system::monotonic(), inner, keys.clone(), verifier, CellLimits::TEST_DEFAULT, scope_q).database(db);
        let db_p = log_address::log_ref(&DbRef { pool: pool_p.clone(), ..db_log.db.clone() });

        // Create a real chain of open heads (cold=0 -> first=1 -> hot=2) so `LiveSegmentReachability`
        // and `retire_pre_barrier_keys` run against real installed heads.
        let cold = db_log.heads().birth(
            &db_log.db, Birth::empty(log_id(db_log.db.db), root_digest(b"root0")),
        ).await.unwrap();
        let Sealed::Hot { head: first, writer: _w1 } = db_log.heads().seal(
            SealEnvelope::new(&db_log.log_ref(), cold.version, Next::Open { checkpoint: None, last_allowed: None }),
        ).await.unwrap() else { unreachable!() };
        let walked_seg = first.value.segment().unwrap();
        let Sealed::Hot { head: hot, writer: w2 } = db_log.heads().seal(
            SealEnvelope::new(&db_log.log_ref(), first.version, Next::Open { checkpoint: None, last_allowed: None }),
        ).await.unwrap() else { unreachable!() };
        let head_seg = hot.value.segment().unwrap();

        assert!(complete_walk(db_log.verifier.as_ref(), &head_seg.genesis, &[head_seg.clone(), walked_seg.clone()], &[], &walked_seg));
        assert!(!complete_walk(db_log.verifier.as_ref(), &head_seg.genesis, &[head_seg.clone()], &[], &walked_seg));
        assert!(!complete_walk(db_log.verifier.as_ref(), &head_seg.genesis, &[head_seg.clone(), walked_seg.clone()], &[], &head_seg));

        let birth_protected = SegmentId(500);
        let restore_protected = SegmentId(501);
        let newer_rival = SegmentId(99);

        // Seal a realistic multi-version chain so `observe_head` matches `hot_head.version` (= 60)
        // while pre-barrier keys have `expected < walked_expected < head_version`.
        let mut current = hot.clone();
        let mut writer = w2;
        while current.version.0 < 30 {
            let Sealed::Hot { head: next, writer: installed } = db_log.heads().seal(
                SealEnvelope::new(&db_log.log_ref(), current.version, Next::Open { checkpoint: None, last_allowed: None }),
            ).await.unwrap() else { unreachable!() };
            (current, writer) = (next, installed);
        }
        let active_head_seg = current.value.segment().unwrap();

        let custom_keys = Arc::new(MemorySegmentKeys::for_scope(scope_id(&dom)));
        let key_mat = Key32::new([3; 32]);
        for i in 1..=20u128 {
            custom_keys.create(&db_p, SegmentId(1000 + i), HeadVersion(i as u64), &key_mat).await.unwrap();
        }
        // Primary-only partial tombstone (Unsettled) behind barrier.
        let unsettled_seg = SegmentId(1050);
        custom_keys.create(&db_p, unsettled_seg, HeadVersion(2), &key_mat).await.unwrap();
        custom_keys.mark_unsettled_retirement(&db_p, unsettled_seg);

        custom_keys.create(&db_p, birth_protected, HeadVersion(1), &key_mat).await.unwrap();
        custom_keys.create(&db_p, walked_seg.id, HeadVersion(25), &key_mat).await.unwrap();
        custom_keys.create(&db_log.log_ref(), active_head_seg.id, HeadVersion(29), &key_mat).await.unwrap();
        custom_keys.create(&db_log.log_ref(), newer_rival, HeadVersion(29), &key_mat).await.unwrap();

        let counted_keys = logkeeper_testkit::CountingSegmentKeys::new(Arc::clone(&custom_keys) as Arc<dyn SegmentKeys>);
        let bounded_log_no_port = DatabaseLog {
            segment_keys: logkeeper_testkit::CountingSegmentKeys::without_inventory(counted_keys.clone()),
            ..db_log.clone()
        };
        let bounded_log = DatabaseLog {
            segment_keys: Arc::clone(&counted_keys) as Arc<dyn SegmentKeys>,
            ..db_log.clone()
        };
        let bounded_reach = LiveSegmentReachability::from_walked(
            &current, &[walked_seg.clone()], &[], [birth_protected, restore_protected],
        ).unwrap();
        writer.send(Lsn(1), vec![Record::new(Bytes::from_static(b"r1"), [0; 32])]).unwrap().await.unwrap();
        let root = Bytes::from_static(b"root1");
        let coverage = writer.checkpoint(Lsn(1), root_digest(&root)).unwrap();
        let proven = ProvenRoot::assumed(db_log.db.clone(), coverage.through, coverage.chain, &root);
        let other = ProvenRoot::assumed(db_log.db.clone(), coverage.through, coverage.chain, b"another root");
        assert!(matches!(bounded_log.name_checkpoint(&coverage, &other).await, Err(Refusal::InvalidBasis)),
            "the proof of another root names no checkpoint");
        let named = bounded_log.name_checkpoint(&coverage, &proven).await.unwrap();
        let admit = |through: Lsn, keys: Arc<dyn SegmentKeys>| {
            let (log, named) = (bounded_log.clone(), named.clone());
            async move {
                logkeeper_contract::admit_covered_keys(
                    log.head_reads().as_ref(), log.segments().as_ref(), keys.as_ref(), &log.log_ref(), through, &named,
                    &[], log.verifier.as_ref(),
                ).await
            }
        };
        assert!(matches!(admit(Lsn(2), Arc::clone(&bounded_log.segment_keys)).await, Err(Refusal::InvalidBasis)),
            "a cut above the checkpoint admits no key");
        assert!(matches!(
            admit(Lsn(1), Arc::new(MemorySegmentKeys::for_scope(scope_id(&dom)))).await, Err(Refusal::Needed { .. })
        ), "a head segment without its live key gives no age to compare");
        let mut auth = PreBarrierAuthorization {
            observed: bounded_log.observe_head().await.unwrap(),
            database: db,
            domain: dom.clone(),
            barrier: PurgedBarrier { segment: SegmentId(900), base: Lsn(1), end: Lsn(1) },
            covered: admit(Lsn(1), Arc::clone(&bounded_log.segment_keys)).await.unwrap(),
            coverage,
            drop_limit: Lsn(1),
            reachability: bounded_reach,
        };
        let foreign = PoolId::new("foreign-domain".to_owned().try_into().unwrap(), "pool-x".to_owned().try_into().unwrap());
        for (segment, pool, expected, dead) in [
            (SegmentId(11), &pool_p, 0, true), (SegmentId(12), &pool_q, 1, true), (SegmentId(100), &foreign, 0, false),
            (birth_protected, &pool_p, 0, false), (restore_protected, &pool_q, 0, false),
            (walked_seg.id, &pool_p, 25, false), (newer_rival, &pool_q, 29, false), (active_head_seg.id, &pool_q, 29, false),
        ] {
            let listed = ListedSegmentKey { segment, owner: group_id(pool), expected: HeadVersion(expected) };
            assert_eq!(auth.dead_key(&listed).is_some(), dead, "{segment}");
        }

        let epoch = auth.observed.writer_epoch;
        auth.observed.edit_projection().writer_epoch = WriterEpoch(epoch.0.wrapping_add(1));
        assert!(bounded_log.check_retirement_head(&auth).await.is_err());
        auth.observed.edit_projection().writer_epoch = epoch;
        bounded_log.check_retirement_head(&auth).await.unwrap();

        let register = |segment| std::future::ready(Ok(crate::release_evidence::listed_retirement(
            bounded_log.log_ref(), segment, auth.barrier.base, auth.drop_limit,
        )));
        let wrong = |_| register(SegmentId(0));
        assert!(bounded_log.retire_pre_barrier_keys(&auth, wrong, &mut None, 8, 4).await.is_err());
        assert!(!custom_keys.is_deleted(SegmentId(1001)));

        // Missing reconciliation port fails closed (`reconciliation_complete == false`, `more_remaining == true`)
        // even while bounding live deletions and witnessing an `L_KEY` deadline.
        let no_port = bounded_log_no_port
            .retire_pre_barrier_keys(&auth, register, &mut None, 8, 4)
            .await
            .unwrap();
        assert_eq!(no_port.retired.len(), 4);
        assert!(no_port.more_remaining);
        assert!(!no_port.reconciliation_complete);
        assert!(no_port.lease_deadline.is_some());

        // Paginated sweep with reconciliation port completes all 20 live keys + primary-only `Unsettled`
        // key via `reconcile` across bounded pages without skipping out-of-expected-order entries.
        let mut cursor = no_port.next_after;
        let mut total_retired = no_port.retired.len();
        let mut completed = false;
        for _ in 0..16 {
            let pass = bounded_log
                .retire_pre_barrier_keys(&auth, register, &mut cursor, 8, 6)
                .await
                .unwrap();
            total_retired += pass.retired.len();
            if !pass.retired.is_empty() {
                assert!(pass.lease_deadline.is_some());
            }
            if !pass.more_remaining && pass.reconciliation_complete && pass.next_after.is_none() {
                completed = true;
                break;
            }
            cursor = pass.next_after;
        }
        assert!(completed, "bounded paginated pre-barrier sweep must converge cleanly");
        assert_eq!(counted_keys.counts.get("list"), 0, "bounded pre-barrier sweep must never call full-domain list()");
        assert!(counted_keys.counts.get("list_page") > 0, "bounded pre-barrier sweep must use paginated list_page()");
        assert_eq!(counted_keys.counts.get("inspect_live"), 1, "one admission inspects the head's key and the sweep asks no more");
        assert_eq!(total_retired, 21, "all 20 live keys plus 1 primary-only unsettled tombstone retired");
        assert!(custom_keys.is_deleted(unsettled_seg), "primary-only unsettled tombstone settled via reconcile");

        // Protected, walked, head, and newer/concurrent keys MUST remain live.
        for kept in [birth_protected, walked_seg.id, active_head_seg.id, newer_rival] {
            assert!(!custom_keys.is_deleted(kept), "reachable or newer key {kept} must stay live");
        }
        for i in 1..=20u128 {
            assert!(custom_keys.is_deleted(SegmentId(1000 + i)));
        }

        // Secondary-only partial tombstone (`Diverged`) fails closed with `Refusal::Corrupted`.
        let diverged_seg = SegmentId(1099);
        // A primary live listing gives no permission to overwrite evidence of divergence.
        custom_keys.create(&db_p, diverged_seg, HeadVersion(1), &key_mat).await.unwrap();
        custom_keys.set_observe_override(
            log_id(db_log.db.db),
            diverged_seg,
            Some(Err(SegmentKeyObservationError::Diverged("secondary-only tombstone".into()))),
        );
        let later = SegmentId(1100);
        custom_keys.create(&db_p, later, HeadVersion(1), &key_mat).await.unwrap();
        let mut failed_at = None;
        let div_err = bounded_log
            .retire_pre_barrier_keys(&auth, register, &mut failed_at, MAX_KEY_DISCOVERY_PAGE, MAX_RESIDUAL_ORPHAN_DELETES_PER_PASS)
            .await
            .unwrap_err();
        assert_eq!(div_err.code, crate::errors::REFUSED_FAULT);
        assert_eq!(failed_at, Some(diverged_seg));
        assert!(custom_keys.has_live(diverged_seg));
        assert!(!custom_keys.is_deleted(later));
        let suffix = bounded_log.retire_pre_barrier_keys(
            &auth, register, &mut failed_at, MAX_KEY_DISCOVERY_PAGE, 1,
        ).await.unwrap();
        assert_eq!(suffix.retired, vec![later]);
        custom_keys.set_observe_override(log_id(db_log.db.db), diverged_seg, None);
        custom_keys.delete(&logkeeper_testkit::dead_key(&db_p, diverged_seg)).await.unwrap();

        // Interleaving head change AFTER authorization aborts immediately with `NO_WRITER` and zero deletes.
        let extra_pre = SegmentId(1088);
        custom_keys.create(&db_p, extra_pre, HeadVersion(1), &key_mat).await.unwrap();
        let Sealed::Hot { .. } = db_log.heads().seal(
            SealEnvelope::new(&db_log.log_ref(), current.version, Next::Open { checkpoint: None, last_allowed: None }),
        ).await.unwrap() else { unreachable!() };
        let fenced_err = bounded_log
            .retire_pre_barrier_keys(&auth, register, &mut None, MAX_KEY_DISCOVERY_PAGE, MAX_RESIDUAL_ORPHAN_DELETES_PER_PASS)
            .await
            .unwrap_err();
        assert_eq!(fenced_err.code, crate::errors::NO_WRITER);
        assert!(!custom_keys.is_deleted(extra_pre), "interleaving head change must prevent any delete");
    }

    #[tokio::test]
    async fn retire_remaining_keys_bounds_deletes_and_fails_closed_without_reconciliation_port() {
        use logkeeper_contract::Key32;

        let db = Uuid::from_u128(907);
        let world = MemoryLog::world(Duration::from_millis(50));
        let verifier = world.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).identities();
        let keys = world.lock().unwrap().segment_keys();
        let scope = named("test", "pool");
        let handle = Arc::new(MemoryLog::handle(
            &world, [1; 32], NodeId(1), cluster(&scope.cell), group_id(&scope.pool),
        ));
        let log_no_port = PoolLog::over(
            rtdb_effects::system::monotonic(),
            Arc::clone(&handle), logkeeper_testkit::CountingSegmentKeys::without_inventory(keys.clone()),
            verifier.clone(), CellLimits::TEST_DEFAULT, scope.clone(),
        ).database(db);
        let log_with_port = PoolLog::over(
            rtdb_effects::system::monotonic(),
            handle, keys.clone(), verifier, CellLimits::TEST_DEFAULT, scope,
        ).database(db);

        let cold = log_no_port.heads().birth(
            &log_no_port.db, Birth::empty(log_id(log_no_port.db.db), root_digest(b"root0")),
        ).await.unwrap();
        let Sealed::Hot { head: hot, writer: _ } = log_no_port.heads().seal(
            SealEnvelope::new(&log_no_port.log_ref(), cold.version, Next::Open { checkpoint: None, last_allowed: None }),
        ).await.unwrap() else { unreachable!() };
        // The keepers take the fence of another holder once the last word of this writer is a quiet window old.
        tokio::time::sleep(Duration::from_millis(100)).await;
        let ended_head = log_no_port.heads().seal(
            SealEnvelope::new(
                &log_no_port.log_ref(),
                hot.version,
                Next::End(Ending::Closed { expected_end: Lsn(0), memo: Bytes::new() }),
            ),
        ).await.unwrap().into_head();
        let no_child = crate::settled_children::SettledChildren::of(db, &ended_head, &[]).unwrap();
        let TerminalSegments::Local { ended, .. } = log_no_port.terminal_segments(&HistoryGivenUp::fixture(db, Lsn(0)), &no_child).await.unwrap() else {
            panic!("expected ended local log");
        };

        let ended = crate::release_evidence::journaled_end(ended);
        let key_mat = Key32::new([4; 32]);
        let total = MAX_TERMINAL_KEY_DELETES_PER_PASS + 5;
        for i in 1..=total {
            keys.create(&log_no_port.log_ref(), SegmentId(2000 + i as u128), HeadVersion(1), &key_mat).await.unwrap();
        }
        assert_eq!(log_no_port.retire_remaining_keys(&ended, &mut None, false).await.unwrap(), NodeKeySweep::Restart);
        let no_port_page = log_no_port
            .retire_remaining_keys_page(&ended, &mut None, 16, 16)
            .await
            .unwrap();
        assert!(!no_port_page.reconciliation_complete);
        assert!(no_port_page.saw_work);

        let diverged = SegmentId(2001);
        keys.set_observe_override(log_id(log_with_port.db.db), diverged,
            Some(Err(SegmentKeyObservationError::Diverged("secondary tombstone".into()))));
        let error = log_with_port.retire_remaining_keys_page(&ended, &mut Some(SegmentId(2000)), 1, 1)
            .await.unwrap_err();
        assert_eq!(error.code, crate::errors::REFUSED_FAULT);
        assert!(keys.has_live(diverged));
        keys.set_observe_override(log_id(log_with_port.db.db), diverged, None);

        // Multi-page restartable terminal cursor retires all keys cleanly across bounded pages.
        let mut cursor = None;
        let mut pages = 0;
        loop {
            let previous = cursor;
            let page = log_with_port
                .retire_remaining_keys_page(&ended, &mut cursor, 16, 16)
                .await
                .unwrap();
            assert!(page.reconciliation_complete);
            pages += 1;
            if let Some(next) = page.next_after {
                if let Some(prev) = previous {
                    assert!(next > prev, "terminal cursor must advance strictly");
                }
                cursor = Some(next);
            } else {
                break;
            }
        }
        assert!(pages >= 5);
        let NodeKeySweep::Continue { after, saw_work: false } =
            log_with_port.retire_remaining_keys(&ended, &mut None, false).await.unwrap()
        else { panic!("a filtered first page does not finish a two-page traversal") };
        assert_eq!(log_with_port.retire_remaining_keys(&ended, &mut Some(after), true).await.unwrap(), NodeKeySweep::Restart);
        assert_eq!(log_with_port.retire_remaining_keys(&ended, &mut Some(after), false).await.unwrap(), NodeKeySweep::Clean);
    }

    #[tokio::test]
    async fn history_holding_and_seal_holding_separate_positive_drop_trim_outage_and_explicit_loss() {
        let db = Uuid::from_u128(902);
        let world = MemoryLog::world(Duration::from_millis(50));
        let verifier = world.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).identities();
        let keys = world.lock().unwrap().segment_keys();
        let scope = named("test", "pool");
        let inner = MemoryLog::handle(
            &world, [1; 32], NodeId(1), cluster(&scope.cell), group_id(&scope.pool),
        );
        let faults = Arc::new(FaultLog::new(inner));
        let db_log = PoolLog::over(
            rtdb_effects::system::monotonic(),
            Arc::clone(&faults), keys.clone(), verifier, CellLimits::TEST_DEFAULT, scope,
        ).database(db);

        let cold = db_log.heads().birth(
            &db_log.db, Birth::empty(log_id(db_log.db.db), root_digest(b"root0")),
        ).await.unwrap();
        let Sealed::Hot { head: first, writer: w1 } = db_log.heads().seal(
            SealEnvelope::new(&db_log.log_ref(), cold.version, Next::Open { checkpoint: None, last_allowed: None }),
        ).await.unwrap() else { unreachable!() };
        let s1 = first.value.segment().unwrap();
        w1.send(Lsn(1), vec![Record::new(Bytes::from_static(b"r1"), [0; 32])])
            .unwrap().await.unwrap();
        let Sealed::Hot { head: second, writer: w2 } = db_log.heads().seal(
            SealEnvelope::new(&db_log.log_ref(), first.version, Next::Open { checkpoint: None, last_allowed: None }),
        ).await.unwrap() else { unreachable!() };
        let s2 = second.value.segment().unwrap();
        let Sealed::Hot { head: third, writer: _w3 } = db_log.heads().seal(
            SealEnvelope::new(&db_log.log_ref(), second.version, Next::Open { checkpoint: None, last_allowed: None }),
        ).await.unwrap() else { unreachable!() };
        drop(w2);

        // 1. Live non-empty predecessor s1 is directly held; active s3 above committed is Uncommitted.
        assert_eq!(
            db_log.segment_holding_from(&second.value, Lsn(1)).await,
            Ok(HistoryHolding::Segment { segment: s1.clone(), end: Some(Lsn(1)) })
        );
        assert_eq!(
            db_log.seal_holding(Lsn(2)).await,
            Ok(HistoryRead::Uncommitted)
        );

        // 2. Quorum wiped predecessor (NotFound) -> explicit Lost(QuorumMissing), NEVER Released.
        faults.inject(LogCall::Predecessor, WriteError::Definite(Refusal::NotFound));
        assert_eq!(
            db_log.segment_holding_from(&second.value, Lsn(1)).await,
            Ok(HistoryHolding::Lost(HistoryLoss {
                from: Lsn(1),
                to: Lsn(1),
                evidence: HistoryLossEvidence::QuorumMissing { segment: s1.id },
            }))
        );

        // 3. Outage on seal_holding_from propagates Refusal::Unreachable (never collapsed to Ok(None)).
        let observed = db_log.observe_head().await.unwrap();
        faults.inject(LogCall::Predecessor, WriteError::Definite(Refusal::Unreachable));
        assert_eq!(
            db_log.seal_holding_from(&observed, Lsn(1)).await,
            Err(Refusal::Unreachable)
        );

        // 4. Empty predecessor s2 (base = 2, end = 1) whose keepers' lease ended (`Lapsed`) -> Lost, NEVER Dropped.
        faults.inject(LogCall::Predecessor, WriteError::Definite(Refusal::Lapsed));
        assert_eq!(
            db_log.segment_holding_from(&third.value, Lsn(1)).await,
            Ok(HistoryHolding::Lost(HistoryLoss {
                from: Lsn(1),
                to: Lsn(1),
                evidence: HistoryLossEvidence::Lapsed { segment: s2.id },
            }))
        );

        // 5. Non-empty s1 whose tombstones the reader judged `Lapsed` (K_{s1} unretired) -> Lost (never Dropped).
        faults.inject(LogCall::Predecessor, WriteError::Definite(Refusal::Lapsed));
        assert_eq!(
            db_log.segment_holding_from(&second.value, Lsn(1)).await,
            Ok(HistoryHolding::Lost(HistoryLoss {
                from: Lsn(1),
                to: Lsn(1),
                evidence: HistoryLossEvidence::Lapsed { segment: s1.id },
            }))
        );

        // 6. A decided `Punctured` (the reader saw K_{s1} retired) on non-empty s1 -> Released(Dropped).
        keys.delete(&logkeeper_testkit::dead_key(&db_log.log_ref(), s1.id)).await.unwrap();
        faults.inject(LogCall::Predecessor, WriteError::Definite(Refusal::Punctured));
        assert_eq!(
            db_log.segment_holding_from(&second.value, Lsn(1)).await,
            Ok(HistoryHolding::Released(HistoryRelease::Dropped { segment: s1.id, through: Lsn(1) }))
        );

        // 7. Trimmed below the floor (`base > at`) -> Released(Trimmed); a trim past the fenced end bounding `at`
        // -> Corrupted; past the end of an unfenced segment -> Uncommitted (bug #3's history); outage -> Unreachable.
        assert_eq!(
            db_log.classify_segment_read_refusal::<BatchSeal>(&s1, Lsn(1), Some(Lsn(1)), Refusal::Trimmed { base: Lsn(2) }).await,
            Ok(HistoryRead::Released(HistoryRelease::Trimmed { through: Lsn(1) }))
        );
        assert_eq!(
            db_log.classify_segment_read_refusal::<BatchSeal>(&s1, Lsn(1), Some(Lsn(1)), Refusal::Trimmed { base: Lsn(1) }).await,
            Err(Refusal::Corrupted)
        );
        assert_eq!(
            db_log.classify_segment_read_refusal::<BatchSeal>(&s1, Lsn(2), Some(Lsn(1)), Refusal::Trimmed { base: Lsn(2) }).await,
            Ok(HistoryRead::Uncommitted)
        );
        assert_eq!(
            db_log.classify_segment_read_refusal::<BatchSeal>(&s1, Lsn(2), None, Refusal::Trimmed { base: Lsn(2) }).await,
            Ok(HistoryRead::Uncommitted)
        );
        assert_eq!(
            db_log.classify_segment_read_refusal::<BatchSeal>(&s1, Lsn(1), Some(Lsn(1)), Refusal::Unreachable).await,
            Err(Refusal::Unreachable)
        );
        assert_eq!(
            db_log.classify_segment_read_refusal::<BatchSeal>(&s1, Lsn(1), Some(Lsn(1)), Refusal::NotFound).await,
            Ok(HistoryRead::Lost(HistoryLoss {
                from: Lsn(1),
                to: Lsn(1),
                evidence: HistoryLossEvidence::QuorumMissing { segment: s1.id },
            }))
        );
    }
}

#[cfg(test)]
mod retirement_observation_tests {
    use super::*;
    use std::time::Duration;
    use logkeeper_contract::{Key32, NodeId, ObjectOperation, SegmentKeyError, SegmentKeys as _};
    use crate::{log_address::{cluster, group_id, log_id, log_ref, scope_id}, memory::named};
    use logkeeper_testkit::{CountingSegmentKeys, MemoryLog, MemorySegmentKeys};

    #[test]
    fn observation_conversion_preserves_every_distinction_without_turning_missing_proof_into_permission() {
        assert_eq!(segment_key_state_from_observation(Ok(SegmentKeyRetirement::Retired)), SegmentKeyState::Tombstoned);
        assert!(SegmentKeyState::Tombstoned.is_tombstoned());
        assert_eq!(segment_key_state_from_observation(Ok(SegmentKeyRetirement::Present)), SegmentKeyState::Live);
        assert!(!SegmentKeyState::Live.is_tombstoned());
        assert_eq!(segment_key_state_from_observation(Ok(SegmentKeyRetirement::Absent)), SegmentKeyState::Missing);
        assert!(!SegmentKeyState::Missing.is_tombstoned());
        assert_eq!(segment_key_state_from_observation(Ok(SegmentKeyRetirement::Unsettled)), SegmentKeyState::Unsettled);
        assert!(SegmentKeyState::Unsettled.is_unsettled());
        assert!(!SegmentKeyState::Unsettled.is_tombstoned());
        assert_eq!(SegmentKeyState::Unsettled.refusal(), None);
        assert_eq!(
            SegmentRetirementProbe::unresolved_refusal(&SegmentKeyState::Unsettled, Some(&Refusal::Punctured)),
            Refusal::Busy
        );
        assert_eq!(
            segment_key_state_from_observation(Err(SegmentKeyObservationError::Retry("busy".into()))),
            SegmentKeyState::Inaccessible(Refusal::Busy)
        );
        assert_eq!(
            segment_key_state_from_observation(Err(SegmentKeyObservationError::Conflict)),
            SegmentKeyState::Inaccessible(Refusal::SegmentKeyConflict)
        );
        assert_eq!(
            segment_key_state_from_observation(Err(SegmentKeyObservationError::Unavailable("outage".into()))),
            SegmentKeyState::Inaccessible(Refusal::Unreachable)
        );
        assert_eq!(
            segment_key_state_from_observation(Err(SegmentKeyObservationError::Denied {
                operation: ObjectOperation::Get,
                object: "keys/dom/log/1/seg/2".into(),
            })),
            SegmentKeyState::Inaccessible(Refusal::StorageDenied {
                operation: ObjectOperation::Get,
                object: "keys/dom/log/1/seg/2".into(),
            })
        );
        assert_eq!(
            segment_key_state_from_observation(Err(SegmentKeyObservationError::Corrupt("bad".into()))),
            SegmentKeyState::Inaccessible(Refusal::Corrupted)
        );
        assert_eq!(
            segment_key_state_from_observation(Err(SegmentKeyObservationError::Diverged("reset".into()))),
            SegmentKeyState::Inaccessible(Refusal::Corrupted)
        );
        assert_eq!(
            segment_key_state_from_observation(Err(SegmentKeyObservationError::Invalid("foreign".into()))),
            SegmentKeyState::Inaccessible(Refusal::InvalidSegmentKey)
        );
    }

    #[tokio::test]
    async fn segment_key_state_and_observe_key_state_use_domain_scoped_observation_across_moved_pools_and_partial_writes() {
        let scope_q = named("test", "pool-q");
        let dom = scope_id(&scope_q.pool.domain);
        let foreign_domain: DomainName = "foreign-domain".to_owned().try_into().unwrap();
        let foreign = scope_id(&foreign_domain);
        let db = Uuid::from_u128(77);
        let other_db = Uuid::from_u128(78);
        let seg = SegmentId(55);

        let world = MemoryLog::world(Duration::from_millis(50));
        let verifier = world.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).identities();
        let mem_keys = Arc::new(MemorySegmentKeys::for_scope(dom.clone()));
        let counted = CountingSegmentKeys::new(Arc::clone(&mem_keys) as Arc<dyn SegmentKeys>);
        let handle = Arc::new(MemoryLog::handle(
            &world, [2; 32], NodeId(2), cluster(&scope_q.cell), group_id(&scope_q.pool),
        ));
        let db_log = PoolLog::over(
            rtdb_effects::system::monotonic(),
            handle, Arc::clone(&counted) as Arc<dyn SegmentKeys>, verifier, CellLimits::TEST_DEFAULT, scope_q.clone(),
        ).database(db);

        let db_other = DbRef { db: other_db, ..db_log.db.clone() };
        let foreign_pool = PoolId::new(foreign_domain, "pool-p".to_owned().try_into().unwrap());
        let db_foreign = DbRef { pool: foreign_pool, ..db_log.db.clone() };
        let db_p = log_ref(&DbRef { pool: named("test", "pool-p").pool, ..db_log.db.clone() });

        // Absent key is Missing (never Tombstoned) and never calls `get`.
        assert_eq!(db_log.segment_key_state(&db_log.db, seg).await, SegmentKeyState::Missing);
        assert_eq!(observe_key_state(counted.as_ref(), &dom, log_id(db), seg).await, SegmentKeyState::Missing);
        assert_eq!(counted.counts.get("get"), 0);
        assert_eq!(counted.counts.get("observe_retirement"), 2);

        // Live key created in pool-p is observed Live from pool-q (moved pool, zero `get`),
        // while live decryption under pool-q still refuses Corrupt.
        let key = Key32::new([9; 32]);
        mem_keys.create(&db_p, seg, HeadVersion(1), &key).await.unwrap();
        assert_eq!(db_log.segment_key_state(&db_log.db, seg).await, SegmentKeyState::Live);
        assert_eq!(observe_key_state(counted.as_ref(), &dom, log_id(db), seg).await, SegmentKeyState::Live);
        assert_eq!(counted.counts.get("get"), 0);
        assert!(matches!(mem_keys.get(&db_log.log_ref(), seg).await, Err(SegmentKeyError::Corrupt(_))));

        // Wrong database and foreign domain fail closed before touching storage on DatabaseLog,
        // and foreign domain is refused InvalidSegmentKey on direct observe_key_state.
        assert_eq!(
            db_log.segment_key_state(&db_other, seg).await,
            SegmentKeyState::Inaccessible(Refusal::InvalidBasis)
        );
        assert_eq!(
            db_log.segment_key_state(&db_foreign, seg).await,
            SegmentKeyState::Inaccessible(Refusal::InvalidBasis)
        );
        assert_eq!(
            observe_key_state(counted.as_ref(), &foreign, log_id(db), seg).await,
            SegmentKeyState::Inaccessible(Refusal::InvalidSegmentKey)
        );

        // One-region partial write is Unsettled (not Tombstoned, not loss).
        mem_keys.mark_unsettled_retirement(&db_p, seg);
        assert_eq!(db_log.segment_key_state(&db_log.db, seg).await, SegmentKeyState::Unsettled);
        assert_eq!(observe_key_state(counted.as_ref(), &dom, log_id(db), seg).await, SegmentKeyState::Unsettled);

        // Settling both regions via delete proves Tombstoned across moved pool-q, while wrong db stays Missing.
        mem_keys.delete(&logkeeper_testkit::dead_key(&db_p, seg)).await.unwrap();
        assert_eq!(db_log.segment_key_state(&db_log.db, seg).await, SegmentKeyState::Tombstoned);
        assert_eq!(observe_key_state(counted.as_ref(), &dom, log_id(db), seg).await, SegmentKeyState::Tombstoned);
        assert_eq!(
            observe_key_state(counted.as_ref(), &dom, log_id(other_db), seg).await,
            SegmentKeyState::Missing
        );

        // Inaccessible outage, conflict, denial, and replica divergence propagate exact refusals.
        for (error, expected) in [
            (SegmentKeyObservationError::Unavailable("primary outage".into()), Refusal::Unreachable),
            (SegmentKeyObservationError::Retry("contended".into()), Refusal::Busy),
            (SegmentKeyObservationError::Conflict, Refusal::SegmentKeyConflict),
            (SegmentKeyObservationError::Diverged("primary reset".into()), Refusal::Corrupted),
            (
                SegmentKeyObservationError::Denied {
                    operation: ObjectOperation::Get,
                    object: "keys/test-domain/log/0/seg/0".into(),
                },
                Refusal::StorageDenied {
                    operation: ObjectOperation::Get,
                    object: "keys/test-domain/log/0/seg/0".into(),
                },
            ),
        ] {
            mem_keys.set_observe_override(log_id(db), seg, Some(Err(error)));
            assert_eq!(db_log.barrier_purged(seg, &[]).await.unwrap_err(), crate::log_error(expected.clone()));
            assert_eq!(
                db_log.segment_key_state(&db_log.db, seg).await,
                SegmentKeyState::Inaccessible(expected.clone())
            );
            assert_eq!(
                observe_key_state(counted.as_ref(), &dom, log_id(db), seg).await,
                SegmentKeyState::Inaccessible(expected)
            );
        }
        mem_keys.set_observe_override(log_id(db), seg, None);
        assert_eq!(counted.counts.get("get"), 0);
    }
}
