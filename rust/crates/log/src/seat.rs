//! The capability to write one database's segment, as its seat holds it.

use std::{
    iter::once,
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicBool, AtomicI64, Ordering},
    },
    time::Duration,
};

use bijection_effects::Monotonic;
use logkeeper_contract::{
    AppendExpectation, AppendSettlement, BatchSeal, BoxFuture, Checkpoint, D_SEG, Digest32,
    DurablePoint, EndCause, Head, HeadLease, HeadVersion, EvidenceVerifier, LeaseClock, LeaseStart, LiveSettlement, Lsn, Next, ReadResult, Record, Refusal, RootBasis, Sealed,
    SegmentId, SegmentReads, SegmentRef, TenureEvidence, TenureSigner, Unknown, UnknownCause, VerifiedAppend,
    VerifiedAppendError, Versioned, WriteError, WriteResult, Writer,
};
use rtdb_history::writer_evidence::segment_genesis_digest;
use rtdb_effects::plan::{MayStop, drive};
use rtdb_value::{coord::DatabaseId, error::Anomaly};
use tokio::{sync::{Notify, OwnedRwLockReadGuard, RwLock, RwLockWriteGuard}, time::Instant};

use crate::{DatabaseLog, append_capacity::{AppendCapacity, AppendKind, PipelineOccupancy}, ends::SettledEnd, held_votes::KeptVotes, lost_end::link::{Birth, Cut, Declared, Linked, Named, continues, cut_told, link}, roll_lead, segment_log::{Asked, Claimed, SealedGroup, Unfenced, holds_head, resends, unfenced}, signed_time::witness_step};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod claims;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod held;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod owed;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod owned;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod selection;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod settle_claims;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod settlement;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod turn;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod seat_w32_step;

use owed::{OwedRows, Reply};
use settle_claims::{Disagrees, Settled};
use settlement::{Found, Seen};
use turn::{Answer, Live, Mark, Onward, Standing, Told};
pub use {held::PacketsHeldNow, owed::NoneOwedNow, owned::HeadOwnedNow};

/// The physical segment installed by the seal, as opened to the seat's registrar.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SegmentOpening {
    pub segment: SegmentId,
    pub base: Lsn,
    pub genesis_digest: Digest32,
}

impl From<&SegmentRef> for SegmentOpening {
    fn from(segment: &SegmentRef) -> Self {
        Self {
            segment: segment.id,
            base: segment.genesis.base,
            genesis_digest: segment_genesis_digest(&segment.genesis.bytes()),
        }
    }
}

/// Registers each segment of a seat, returning success only once the registration is durable.
pub trait SegmentRegistrar: Send + Sync {
    /// An opaque key for the registration binding on this seat.
    /// A replacement registrar with the same key can reuse a durable acknowledgement for the same segment.
    fn binding(&self) -> u128;

    fn register(&self, opening: SegmentOpening) -> futures::future::BoxFuture<'static, rtdb_value::error::Result<()>>;
}

#[derive(Default)]
struct SegmentRegistration {
    registrar: Option<Arc<dyn SegmentRegistrar>>,
    acknowledged: Option<(SegmentId, u128)>,
}

fn loss_undeclared(db: uuid::Uuid) -> Anomaly {
    Anomaly::from_code(crate::errors::LOSS_UNDECLARED, format!("{db}'s declared loss has not been sealed on its predecessor"))
}

/// The one `Box<dyn Writer>` a seal returned for a database's segment, held for the seat's appender and flusher: a
/// Monitor, whose roll and withdrawal wait until every call in flight on the capability has returned.
///
/// The pipeline appends with the database unlocked while the flusher checkpoints under its lock, so both reach the
/// capability here. Only [`Seat::roll`] swaps it, in place, and only [`Seat::withdraw`] takes it out, once.
/// After that every call refuses `Fenced`, as Logkeeper's own handle does once fenced: nothing was sent.
///
/// Several appends may be in flight at once (Logkeeper API-v1 §5.4): each [`Seat::send`] claims its positions and
/// returns at once, and its [`VerifiedPending`] shares the capability until its outcome returns, so a roll or a withdrawal still
/// waits for every append in flight.
///
/// A fenced reseal never rolls in place. Fenced means another writer may hold authority, so the writer tears down and
/// re-wakes through the fenced path; only a roll whose segment is unfenced ([`Seat::unfenced`]) keeps the seat.
pub struct Seat {
    // Bound once before the first seated send, across rolls and same-segment resumptions.
    settlement_origin: std::sync::OnceLock<(DatabaseLog, u64)>,
    clock_offset_us: AtomicI64,
    #[cfg(feature = "test-fixtures")]
    pub(crate) stamp_rounds: AtomicI64,
    held: Arc<RwLock<Option<Box<dyn Writer>>>>,
    /// A roll, a withdrawal or a registration waits for the capability ([`Self::exclusive`]).
    asked: Notify,
    /// Set once this seat permanently yields or loses its capability (`withdraw` or failed fenced roll).
    withdrawn: Arc<AtomicBool>,
    /// The rows this seat may hold above its reader's prefix. Settled before the stand that forgets an unknown outcome is
    /// published.
    owed: Arc<Mutex<OwedRows>>,
    /// Replaced whole, and by a roll only while it holds `held` for writing.
    stand: Mutex<Arc<Stand>>,
    lifetime: Duration,
    archive_limit: Option<u64>,
    append_capacity: Option<Arc<AppendCapacity>>,
    /// The logical database this seat's appends are counted for when it is not the database its segment names: a shard
    /// of a placed database appends to a physical database of its own, whose appends are demand on the logical one
    /// (SHARD-v2 R46).
    attributed_to: Option<uuid::Uuid>,
    pipeline_occupancy: Arc<PipelineOccupancy>,
    runtime_now: Box<dyn Fn() -> std::time::Instant + Send + Sync>,
    /// The clock the head lease is measured on, which keeps counting while the host is suspended
    /// ([`bijection_effects::Monotonic::through_suspend`]). `runtime_now` stops during a suspend, so it never ends the lease;
    /// a seat without this clock holds no head lease.
    lease_clock: Option<SeatLease>,
    /// A seat with this gate sends only after its current segment's registration is acknowledged.
    registration: Option<Mutex<SegmentRegistration>>,
    cell_write_fence: Option<Arc<dyn crate::database_scope::CellWriteFence>>,
    /// Oldest first, including the latest installed successor while its capability
    /// awaits packet reads, authority or registration. Only publication clears it.
    unpublished_successors: Mutex<Vec<SegmentRef>>,
}

/// One packet that an opening still owes an answer for.
type RetainedClaim = claims::Retained<AppendExpectation>;

impl MayStop<Refusal> for RetainedClaim {}

/// Where a seat's capability writes and the segments below it that its reads reach: one value, which a roll replaces
/// whole, so a reader never sees a segment without the tail that leads to it.
#[derive(Clone, Debug)]
pub struct Stand {
    /// The segment the capability appends to.
    pub segment: SegmentRef,
    /// The exact versioned `Hot` head whose CAS installed `segment`, carried directly from Logkeeper's `Writer`.
    pub installed_head: Option<Versioned<Head>>,
    /// The fenced segments that hold the records between the root the writer opened from and `segment`, oldest first.
    pub tail: Vec<SegmentRef>,
    /// Every segment this seat has owned across its own in-place rolls.
    own_segments: std::collections::BTreeSet<SegmentId>,
    installed: std::time::Instant,
    pub(crate) witnesses: crate::time::WitnessRounds,
    /// A loss of authority on this segment.
    fence_seen: Arc<AtomicBool>,
    /// An append whose outcome requires a fence and recovery of this segment's final end.
    unknown_seen: Arc<AtomicBool>,
    /// Distinct pre-reply identities still owed by this opening, including later pipelined packets.
    retained_claims: Arc<Mutex<Vec<RetainedClaim>>>,
    /// The head lease of the latest send, on the seat's lease clock, of an append a quorum acknowledged.
    head_lease: Arc<Mutex<Option<HeadLease>>>,
    /// The keeper-witnessed instant before which [`Seat::recover_append`] does not fence this segment over appends a
    /// live settlement found undecided: set by the first `Undecided` round, so a retry continues the same wait.
    undecided: Arc<Mutex<Option<crate::time::WitnessedDeadline>>>,
    /// The keeper votes of the last acknowledged append of `segment`, stored before the segment is fenced.
    votes: Arc<Mutex<Option<KeptVotes>>>,
    /// The last send was refused because the key home did not give the segment key back, and no read of it worked since.
    key_refused: Arc<AtomicBool>,
}

/// A refusal of the recovery operation is distinct from a failed read of an
/// earlier packet. In the latter case the append is still in custody, even
/// when the evidence read itself failed definitively.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RecoveryError {
    Write(WriteError),
    Settlement(Refusal),
}

/// A later settlement pass cannot fix missing history, restore storage
/// permissions, or resolve conflicting signatures. Keep custody and stop.
pub fn settlement_stops_writer(refusal: &Refusal) -> bool {
    matches!(refusal, Refusal::EndUnrecorded | Refusal::StorageDenied { .. } | Refusal::Equivocated { .. })
}

impl From<WriteError> for RecoveryError {
    fn from(error: WriteError) -> Self { Self::Write(error) }
}

impl From<Refusal> for RecoveryError {
    fn from(refusal: Refusal) -> Self { Self::Write(WriteError::Definite(refusal)) }
}

/// How [`Seat::recover_append`] settled the unknown appends of its segment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Recovered {
    /// A quorum held every batch the writer sent, through `through`: the writer continues on the same segment, under a
    /// fresh stand, without a fence (`Writer::settle_live`).
    Resumed { through: SettledEnd },
    /// The segment was fenced and the writer rolled onto a successor whose predecessor ends at `end`.
    Rolled { end: SettledEnd },
}

/// What a live settlement leaves a recovery to do.
enum LivePath {
    Resumed(SettledEnd),
    Fence,
}

/// The keeper-witnessed time a recovery waits, from the first `Undecided` round, for an append still in flight to land
/// at a quorum before it fences: it lets a transient loss settle live. It decides only when the fence comes, never
/// whether an append is acknowledged, so it bears on progress, not safety.
///
/// Its deadline is Logkeeper's armed deadline on the first round's witnessed ceiling (`WitnessedDeadline::after`,
/// `logkeeper_law::arm_deadline`) and a fence waits for a `Past` verdict of `judge_witness` on a later round: whatever
/// this length, the fence comes no earlier than this long after that round began
/// (Lean `RTDB.System.Assumptions.armed_wait_lapses_after_its_length`), and no host clock decides it.
const UNDECIDED_WAIT: Duration = Duration::from_secs(2);

/// What judges a seat's head lease, installed once with the capability. The issuing log's policy can
/// widen during a pending append, so read it at use, never at installation.
struct SeatLease {
    clock: LeaseClock,
    quiet: Duration,
    holder_rate_ppm: Box<dyn Fn() -> u32 + Send + Sync>,
}

/// Identity of one physical capability, independent of the retained read tail.
/// A weak reference pins the allocation identity without retaining retired segments.
#[derive(Clone, Debug)]
pub(crate) struct Opening {
    segment: SegmentId,
    fence: std::sync::Weak<AtomicBool>,
}

impl Stand {
    pub fn same_opening(&self, other: &Self) -> bool {
        self.segment.id == other.segment.id && Arc::ptr_eq(&self.fence_seen, &other.fence_seen)
    }

    pub(crate) fn opening(&self) -> Opening {
        Opening { segment: self.segment.id, fence: Arc::downgrade(&self.fence_seen) }
    }

    pub(crate) fn matches_opening(&self, opening: &Opening) -> bool {
        self.segment.id == opening.segment && opening.fence.ptr_eq(&Arc::downgrade(&self.fence_seen))
    }

    /// A stand seated now: its writer rolls one `roll_lead` before `lifetime` from here.
    fn seated(
        segment: SegmentRef, installed_head: Option<Versioned<Head>>, tail: Vec<SegmentRef>, installed: std::time::Instant,
    ) -> Self {
        let own_segments = std::collections::BTreeSet::from([segment.id]);
        Self::seated_with_owned(segment, installed_head, tail, own_segments, installed)
    }

    fn seated_with_owned(
        segment: SegmentRef, installed_head: Option<Versioned<Head>>, tail: Vec<SegmentRef>,
        own_segments: std::collections::BTreeSet<SegmentId>, installed: std::time::Instant,
    ) -> Self {
        Self {
            segment, installed_head, tail, own_segments, installed, witnesses: Default::default(),
            fence_seen: Arc::default(), unknown_seen: Arc::default(), retained_claims: Arc::default(),
            head_lease: Arc::default(), undecided: Arc::default(), votes: Arc::default(), key_refused: Arc::default(),
        }
    }

    /// This stand once a live settlement resumed its writer on the same segment: a new opening, so no packet, prefix or
    /// witness captured under the unknown outcome counts as current, and no head lease until a new append is
    /// acknowledged. The segment's age still runs from its installation. A fence another observer marks on this stand
    /// after the resumption's authority check is not carried over: the next append still needs a quorum, which a fencing
    /// writer has removed, so it fails `Fenced` and marks the new stand.
    fn resumed(&self) -> Self {
        Self {
            segment: self.segment.clone(), installed_head: self.installed_head.clone(), tail: self.tail.clone(),
            own_segments: self.own_segments.clone(), installed: self.installed, witnesses: Default::default(),
            fence_seen: Arc::default(), unknown_seen: Arc::default(), retained_claims: Arc::default(),
            head_lease: Arc::default(), undecided: Arc::default(), votes: Arc::clone(&self.votes),
            key_refused: Arc::clone(&self.key_refused),
        }
    }

    /// Whether `segment` is this seat's active segment or one it rolled off in place.
    pub fn owns_segment(&self, segment: SegmentId) -> bool {
        self.segment.id == segment || self.own_segments.contains(&segment)
    }

    /// An observation that rules out using this segment's local lease, including a foreign head.
    pub fn mark_fenced(&self) { self.fence_seen.store(true, Ordering::Release); }

    /// An observation that an append outcome on this segment is uncertain (rejected, wrong-end, unbound, or lost task),
    /// ending the head lease, blocking ordinary in-place rolls, and requiring fenced recovery.
    pub fn mark_unknown(&self) { self.unknown_seen.store(true, Ordering::Release); }

    /// A send was refused for want of the segment key. It bears on no authority: the writer keeps its segment.
    pub(crate) fn mark_key_refused(&self) { self.key_refused.store(true, Ordering::Release); }

    pub fn clear_key_refused(&self) { self.key_refused.store(false, Ordering::Release); }

    pub fn key_refused(&self) -> bool { self.key_refused.load(Ordering::Acquire) }

    /// Retain the original packet even when another unresolved claim starts earlier.
    pub fn mark_unknown_claim(&self, claim: AppendExpectation) {
        let mut retained = lock(&self.retained_claims);
        if seat_w32_step::retains_claim(claim.segment() == self.segment.id, claim.is_empty()) {
            RetainedClaim::Uncertain(claim).retain(&mut retained);
        }
        // An observer taking this lock must see the latch with the retained packet.
        self.mark_unknown();
    }

    /// Called under the capability read guard. Recovery takes the exclusive
    /// guard before snapshotting, so a later drop cannot add a missing reply.
    fn retain_verified(&self, claim: AppendExpectation) {
        RetainedClaim::Verified(claim).retain(&mut lock(&self.retained_claims));
    }

    /// Keeps the votes of `append` if it reaches past the kept ones. Called under the capability read guard, so a seat
    /// that takes the exclusive guard to fence the segment reads the last of them.
    fn keep_votes(&self, append: &VerifiedAppend) {
        if let Some(next) = KeptVotes::of(append) {
            let mut kept = lock(&self.votes);
            *kept = Some(KeptVotes::latest(kept.take(), next));
        }
    }

    /// Snapshot of this stand's latest append votes, to be checked against the requested batch.
    pub fn latest_votes(&self) -> Option<KeptVotes> { lock(&self.votes).clone() }

    pub(crate) fn observed_reply(&self, claim: AppendExpectation) {
        let mut retained = lock(&self.retained_claims);
        // Historical observation cannot discharge an unknown opening on a later recovery attempt.
        if self.unknown_seen() { return; }
        RetainedClaim::discharge(&mut retained, claim);
    }

    fn retained_claims(&self) -> Vec<RetainedClaim> { lock(&self.retained_claims).clone() }

    pub fn fence_seen(&self) -> bool { self.fence_seen.load(Ordering::Acquire) }

    pub fn unknown_seen(&self) -> bool { self.unknown_seen.load(Ordering::Acquire) }

    /// Whether no fence or unknown append outcome has been observed on this stand.
    pub fn is_current_authority(&self) -> bool { self.standing(false) == Standing::Open }

    fn standing(&self, withdrawn: bool) -> Standing { turn::standing(self.fence_seen(), withdrawn, self.unknown_seen()) }

    /// The segment in this stand covering `at`, paired with its certified sealed end
    /// (`None` for the active segment, `Some(successor.predecessor_end())` for fenced tail segments).
    pub fn segment_holding(&self, at: Lsn) -> Option<(&SegmentRef, Option<Lsn>)> {
        let (segment, end) = selection::select(at.0, &self.segment, &self.tail, |segment| segment.genesis.base.0)?;
        Some((segment, end.map(Lsn)))
    }

    /// The oldest position the seat reads: only the writer drops a segment, and only under a checkpoint through its end.
    pub fn floor(&self) -> Lsn {
        self.tail.first().unwrap_or(&self.segment).genesis.base
    }

    /// Whether `page` opens the first position of a segment that continues `stood` through one or more empty
    /// intervening segments already retained in this stand. Every intervening segment must start at `page.base`
    /// (so it holds zero records before the next segment), carry `chain_base(id)` at `stood.last()`, and name
    /// the preceding segment's end digest in its genesis predecessor back to `stood`.
    pub(crate) fn continues_across_empty(
        &self,
        stood: logkeeper_contract::Tail,
        page: &logkeeper_contract::AcceptedPage,
    ) -> bool {
        if page.segment == stood.segment() || page.opening().last() != stood.last() {
            return false;
        }
        if page.base.0 == 0 || page.base.0 - 1 != stood.last().0 {
            return false;
        }
        let Some(prev) = page.previous else { return false };
        if prev.segment() == stood.segment() {
            return false;
        }
        let Some(before) = (if self.segment.id == page.segment {
            Some(self.tail.as_slice())
        } else {
            self.tail
                .iter()
                .position(|segment| segment.id == page.segment)
                .and_then(|pos| self.tail.get(..pos))
        }) else {
            return false;
        };
        let mut target = (prev.segment(), prev.last(), prev.chain());
        let mut crossed = false;
        for candidate in before.iter().rev() {
            if target.0 == stood.segment()
                && target.1 == stood.last()
                && logkeeper_contract::digest_eq(&target.2, &stood.chain())
            {
                return crossed;
            }
            if candidate.id != target.0 || candidate.genesis.base != page.base || target.1 != stood.last() {
                return false;
            }
            if !logkeeper_contract::digest_eq(&target.2, &logkeeper_contract::chain_base(candidate.id)) {
                return false;
            }
            let Some(next) = (match &candidate.genesis.predecessor {
                logkeeper_contract::Predecessor::Segment { id, end, chain, .. } => Some((*id, *end, *chain)),
                logkeeper_contract::Predecessor::Checkpoint(cp) => Some((cp.genesis().id(), cp.through, cp.chain)),
                logkeeper_contract::Predecessor::Empty | logkeeper_contract::Predecessor::Root { .. } => None,
            }) else {
                return false;
            };
            target = next;
            crossed = true;
        }
        crossed
            && target.0 == stood.segment()
            && target.1 == stood.last()
            && logkeeper_contract::digest_eq(&target.2, &stood.chain())
    }

    /// Re-evaluate the retained certificate at use. Ownership survives eviction,
    /// but the predecessor end cannot be recovered from a later successor.
    fn prior_roll(&self, from: SegmentId) -> WriteResult<Lsn> {
        let rolled = self.rolled_end(from).map(|end| end.0);
        match selection::prior_roll(self.fence_seen(), rolled, self.owns_segment(from)) {
            selection::PriorRoll::Ended(end) => Ok(Lsn(end)),
            selection::PriorRoll::Unknown => Err(WriteError::unknown(UnknownCause::Append)),
            selection::PriorRoll::Fenced => Err(Refusal::Fenced.into()),
        }
    }

    /// The end of `from` that this seat's own roll off `from` recovered, derived strictly from
    /// an authentic owned successor segment naming `from` as its `Predecessor::Segment`.
    /// Returns `None` if `from` is unrelated to this seat, is still active, or its immediate
    /// owned successor is no longer retained in this stand.
    pub fn rolled_end(&self, from: SegmentId) -> Option<Lsn> {
        let between = self.intervening(from)?;
        Some(between.first().unwrap_or(&self.segment).genesis.predecessor_end())
    }

    /// Strictly between the old segment and this opening, oldest first.
    /// Every retained step must belong to this seat and name the preceding
    /// segment. Losing even one intervening opening withholds the path.
    pub(crate) fn intervening(&self, from: SegmentId) -> Option<&[SegmentRef]> {
        if !self.owns_segment(from) || self.segment.id == from {
            return None;
        }
        selection::between(from.0, &self.segment, &self.tail, |segment| {
            let logkeeper_contract::Predecessor::Segment { id, .. } = &segment.genesis.predecessor else {
                return None;
            };
            self.owns_segment(segment.id).then_some((segment.id.0, id.0))
        })
    }
}

const DEFAULT_WITNESS_MARGIN_US: u64 = 250_000;
const MAX_ADAPTIVE_MARGIN_US: u64 = 1_000_000;
/// The offset of a clock that is further behind the keepers' than the limit allows.
const OUT_OF_LIMIT: i64 = i64::MAX;

impl Seat {
    pub(crate) fn accepts_epoch(&self, epoch: u64) -> bool {
        turn::tenure_holds(true, self.settlement_origin.get().map(|(_, sending_epoch)| (*sending_epoch, true)), epoch)
    }

    pub(crate) fn bind_origin(&self, log: &DatabaseLog, epoch: u64) -> WriteResult<&DatabaseLog> {
        if self.stand().segment.db() != &log.db {
            return Err(Refusal::Fenced.into());
        }
        let (origin, sending_epoch) = self.settlement_origin.get_or_init(|| (log.clone(), epoch));
        if !turn::tenure_holds(true, Some((*sending_epoch, origin.db == log.db)), epoch) {
            return Err(Refusal::Fenced.into());
        }
        Ok(origin)
    }

    /// Whether `segment` is this seat's active segment or one it rolled off in place.
    pub fn owns_segment(&self, segment: SegmentId) -> bool {
        self.stand().owns_segment(segment)
    }

    /// A proposal for an inclusive append bound. Only signed replies establish time. `None` while this host's clock is too far
    /// behind the keepers' to propose any: a write asks them for its time first.
    pub fn propose_witness_ceiling(&self, local_wall_us: i64) -> Option<i64> {
        let offset = self.clock_offset_us.load(Ordering::Relaxed);
        seat_w32_step::witness_ceiling(local_wall_us, offset, DEFAULT_WITNESS_MARGIN_US as i64, OUT_OF_LIMIT)
    }

    /// Whether [`Self::propose_witness_ceiling`] proposes nothing.
    pub fn proposes_no_ceiling(&self) -> bool { self.clock_offset_us.load(Ordering::Relaxed) == OUT_OF_LIMIT }

    /// The offset is what the last accepted append shows, so it falls as well as grows.
    pub fn observe_append_witness(&self, decided_wall_us: i64, witness: logkeeper_contract::TimeWitness) {
        self.set_clock_offset(witness_step::shown(
            decided_wall_us, witness.lo, witness.hi, MAX_ADAPTIVE_MARGIN_US, crate::wall_gap::TIME_LIMIT_US,
        ));
    }

    /// Every keeper refused an append whose ceiling a quorum's clocks had passed, at `wall_us` or later.
    pub fn observe_wall_ahead(&self, local_wall_us: i64, wall_us: i64) {
        self.set_clock_offset(witness_step::learned(
            local_wall_us, wall_us, DEFAULT_WITNESS_MARGIN_US, crate::wall_gap::TIME_LIMIT_US,
        ));
    }

    fn set_clock_offset(&self, offset: Option<i64>) {
        self.clock_offset_us.store(offset.unwrap_or(OUT_OF_LIMIT), Ordering::Relaxed);
    }

    /// Acquires a `Hot` seal for `log` over the head `decided`, whose control section must still stand.
    ///
    /// Before seating a loss-born database, the predecessor's checked `End` must name this child
    /// and its exact durable base. Both sides come from the checked heads of their logs.
    ///
    /// Later terms have no `loss_predecessor` to recheck.
    pub async fn seal_hot(
        log: &DatabaseLog,
        decided: &Versioned<Head>,
        loss_predecessor: Option<DatabaseId>,
    ) -> rtdb_value::error::Result<WriteResult<Sealed>> {
        let linked = if let Some(lost) = loss_predecessor {
            let child = log.head().await.map_err(crate::log_error)?;
            if child.version != decided.version {
                return Ok(Err(Refusal::HeadMoved { current: Box::new(child) }.into()));
            }
            log.check_head(&child.value).map_err(crate::log_error)?;
            let Head::Cold(image) = &child.value else {
                return Err(loss_undeclared(log.database()));
            };
            verify_loss_link(log, lost, &image.basis).await?
        } else {
            Linked::no_loss()
        };
        Ok(Self::seal_linked(log, decided, linked).await)
    }

    async fn seal_linked(log: &DatabaseLog, decided: &Versioned<Head>, _linked: Linked) -> WriteResult<Sealed> {
        log.seal_hot_decided(decided).await
    }

    /// The seat of `writer`, above the fenced segments `tail`, oldest first.
    pub fn new(
        writer: Box<dyn Writer>,
        tail: Vec<SegmentRef>,
        runtime_now: impl Fn() -> std::time::Instant + Send + Sync + 'static,
    ) -> Self {
        Self::holding(writer.segment().clone(), tail, Some(writer), runtime_now)
    }

    /// The seat of a reader of `segment` above `tail`, which holds no capability: every write refuses `Fenced`, with
    /// nothing sent.
    pub fn reading(
        segment: SegmentRef,
        tail: Vec<SegmentRef>,
        runtime_now: impl Fn() -> std::time::Instant + Send + Sync + 'static,
    ) -> Self {
        Self::holding(segment, tail, None, runtime_now)
    }

    fn holding(
        segment: SegmentRef,
        tail: Vec<SegmentRef>,
        writer: Option<Box<dyn Writer>>,
        runtime_now: impl Fn() -> std::time::Instant + Send + Sync + 'static,
    ) -> Self {
        let installed_head = writer.as_ref().map(|writer| writer.installed_head().clone());
        let withdrawn = Arc::new(AtomicBool::new(writer.is_none()));
        let database = DatabaseId::from_uuid(crate::log_address::database(segment.db()));
        let owed = match &writer {
            Some(_) => OwedRows::opened(database, segment.genesis.predecessor_end().0),
            None => OwedRows::foreign(database),
        };
        Self {
            settlement_origin: Default::default(),
            held: Arc::new(RwLock::new(writer)),
            asked: Notify::new(),
            withdrawn,
            owed: Arc::new(Mutex::new(owed)),
            stand: Mutex::new(Arc::new(Stand::seated(segment, installed_head, tail, runtime_now()))),
            lifetime: D_SEG,
            archive_limit: None,
            append_capacity: None,
            attributed_to: None,
            pipeline_occupancy: Arc::default(),
            runtime_now: Box::new(runtime_now),
            lease_clock: None,
            registration: None,
            cell_write_fence: None,
            unpublished_successors: Mutex::default(),
            clock_offset_us: AtomicI64::new(0),
            #[cfg(feature = "test-fixtures")]
            stamp_rounds: AtomicI64::new(0),
        }
    }

    /// Only the opening log supplies the suspend clock, quiet period and
    /// live policy. Replacing a clock requires a fresh seat with no sends.
    pub fn leased(
        log: &DatabaseLog,
        observed: &crate::scoped_head::HeadObservation,
        writer: Box<dyn Writer>,
        tail: Vec<SegmentRef>,
        runtime_now: impl Fn() -> std::time::Instant + Send + Sync + 'static,
    ) -> ReadResult<Self> {
        let installed = writer.installed_head();
        if writer.segment().db() != &log.db || installed.pool != log.db.pool
            || installed.value != Head::hot(writer.segment().genesis.clone())
            || observed.head.version < installed.version
        {
            return Err(Refusal::Fenced);
        }
        let named = observed.opened_by(writer.as_ref()).ok_or(Refusal::Fenced)?;
        let mut seat = Self::new(writer, tail, runtime_now);
        seat.settlement_origin = std::sync::OnceLock::from((log.clone(), named.epoch()));
        let clock = Arc::clone(&log.monotonic);
        let policy = log.clone();
        Ok(seat.with_lease_clock(clock, log.limits.quiet(), move || policy.policy_floor().max_rate_ppm))
    }

    fn with_lease_clock(
        mut self, port: Arc<dyn Monotonic>, quiet: Duration, holder_rate_ppm: impl Fn() -> u32 + Send + Sync + 'static,
    ) -> Self {
        self.lease_clock = Some(SeatLease {
            clock: LeaseClock::new(port), quiet, holder_rate_ppm: Box::new(holder_rate_ppm),
        });
        self
    }

    /// Enables the registration gate before the seat is shared.
    pub fn with_segment_registration(mut self) -> Self {
        self.registration = Some(Mutex::new(SegmentRegistration::default()));
        self
    }

    pub fn with_cell_write_fence(mut self, fence: Option<Arc<dyn crate::database_scope::CellWriteFence>>) -> Self {
        self.cell_write_fence = fence;
        self
    }

    /// Installs the registrar for this seat and obtains a durable acknowledgement for its current segment.
    /// A roll uses the installed registrar before releasing its fresh capability for appends.
    pub async fn register_segment(&self, registrar: Arc<dyn SegmentRegistrar>) -> rtdb_value::error::Result<()> {
        let Some(registration) = &self.registration else { return Ok(()) };
        let binding = registrar.binding();
        let held = self.exclusive().await;
        let writer = held.as_ref().ok_or_else(crate::no_writer)?;
        let segment = writer.segment();
        {
            let mut state = lock(registration);
            state.registrar = Some(Arc::clone(&registrar));
            if state.acknowledged == Some((segment.id, binding)) {
                return Ok(());
            }
            // A cancelled or failed change of binding cannot borrow the previous receipt.
            state.acknowledged = None;
        }
        registrar.register(SegmentOpening::from(segment)).await?;
        lock(registration).acknowledged = Some((segment.id, binding));
        Ok(())
    }

    /// Whether the gate for registrations, where the seat has one, lets its segment be used.
    fn is_registered(&self) -> bool {
        let acknowledged = self.registration.as_ref()
            .and_then(|registration| lock(registration).acknowledged.map(|(registered, _)| registered.0));
        turn::registered(self.registration.is_some(), acknowledged, self.stand().segment.id.0)
    }

    pub fn with_append_capacity(mut self, capacity: Option<Arc<AppendCapacity>>) -> Self {
        self.append_capacity = capacity;
        self
    }

    /// Counts this seat's appends as demand on `logical`, not on the database its segment names (SHARD-v2 R46): a shard
    /// of a placed database appends to a physical database of its own, and placement ranks the logical one. `None`
    /// keeps the segment's own database, which home's seat and every unsharded database's is.
    pub fn attributed_to(mut self, logical: Option<uuid::Uuid>) -> Self {
        self.attributed_to = logical;
        self
    }

    /// The database this seat's appends are counted for: the logical one a shard names, else its segment's.
    fn demand_database(&self, stand: &Stand) -> u128 {
        self.attributed_to.map_or(stand.segment.genesis.db.db.0, |logical| logical.as_u128())
    }

    pub(crate) fn append_tick(&self) -> bijection_effects::Tick {
        bijection_effects::Tick::from_std((self.runtime_now)())
    }

    /// The node's capacity estimator this seat's appends feed, if it has one.
    pub fn append_capacity(&self) -> Option<&Arc<AppendCapacity>> { self.append_capacity.as_ref() }

    /// A writer whose client rolls segments after `lifetime` rather than `D_SEG`.
    #[cfg(test)]
    pub fn rolling_within(self, lifetime: Duration) -> Self { Self { lifetime, ..self } }

    pub fn with_archive_limit(self, records: u64) -> Self {
        Self { archive_limit: Some(records), ..self }
    }

    /// The stand as published now, which a roll in flight has not replaced yet.
    pub fn stand(&self) -> Arc<Stand> { Arc::clone(&lock(&self.stand)) }

    /// The stand once no roll is in flight.
    pub async fn settled(&self) -> Arc<Stand> {
        let _held = self.held.read().await;
        self.stand()
    }

    pub fn segment(&self) -> SegmentRef { self.stand().segment.clone() }

    /// Whether this seat was constructed without a writer capability or has permanently yielded it.
    pub fn is_withdrawn(&self) -> bool { self.withdrawn.load(Ordering::Acquire) }

    /// Whether a prefix applied through `head` holds every row of this seat's segments and of their predecessor: no append
    /// is in flight or lost, and none known to be stored ends above `head`. A seat with no capability always owes, because
    /// it does not know what its segment's writer appends.
    pub fn owes_no_row_above(&self, head: Lsn) -> Option<NoneOwedNow> { lock(&self.owed).lend(head.0) }

    /// Whether this segment still excludes every successor's fence, so the writer may answer at its applied head with
    /// no Logkeeper round. An acknowledged append (including an RTDB witness beacon) refreshed a quorum's silence timers
    /// at receipt, and a successor's fence needs an intersecting quorum, so at least one keeper must first see a full
    /// quiet window. The elapsed time runs from the local send of the latest append a quorum acknowledged, before every
    /// such receipt, on the seat's lease clock, which counts a host suspend. Logkeeper's rule decides
    /// (`logkeeper_contract::LeaseClock::holds`, CONTRACT §5 "Writer authority and the head lease"): the lease clock's own
    /// rate bound `holder_rate_ppm` and the rate the members that acknowledged that append signed on it, against the
    /// keepers' `quiet`. This seat adds the signals that end it early: a call that showed the segment fenced, an append
    /// of unknown outcome, a writer due to reseal. It compares no clocks across machines. A restarted or duplicate
    /// process under the same node identity cannot fence before `quiet` either: only this capability's segment key
    /// skips the keepers' quiet window.
    ///
    /// The judgment's last read is the capability's `needs_reseal`, after the clock: a holder fence of this segment
    /// (`HolderFence`, from any path that reaches Logkeeper's `fence_recover` while this process holds the writer: a
    /// seal over the `Hot` head, a reseal, a maintenance fence) exists only once that writer is broken `Fenced` under its
    /// state lock (`WriterCore::relinquish`), so a judgment that reads `needs_reseal` false is ordered before the fence
    /// lands, and the read it admits linearizes there. No path needs to hold `held` for writing to keep this order.
    pub(crate) fn has_head_lease(&self) -> bool {
        let Ok(held) = self.held.try_read() else { return false };
        let Some(writer) = held.as_ref() else { return false };
        let stand = self.stand();
        let Some(judge) = self.lease_clock.as_ref() else { return false };
        let Some(lease) = lock(&stand.head_lease).clone() else { return false };
        let holder_rate_ppm = (judge.holder_rate_ppm)();
        let lease_holds = judge.clock.holds(&lease, stand.segment.db(), judge.quiet, holder_rate_ppm);
        let standing = stand.standing(self.is_withdrawn());
        // The last read, after the clock and the flags.
        turn::leads(lease_holds, standing, writer.needs_reseal())
    }

    /// Reads the head with the stand fixed, so a reply from before an in-place roll cannot invalidate its successor, and
    /// verifies the exact active segment at the epoch this seat holds, where the register records epochs. A caller that
    /// acts at another epoch is refused.
    pub async fn observe_head_at(&self, log: &DatabaseLog, epoch: u64) -> ReadResult<(rtdb_value::coord::WriterEpoch, bool)> {
        let held = self.held_tenure(log, epoch).ok_or(Refusal::Fenced)?;
        let _capability = self.held.read().await;
        let observed = log.observe_head().await?;
        let stand = self.stand();
        let owns_head = observed.names_segment(&stand.segment, held).is_some();
        if !owns_head { stand.mark_fenced(); }
        Ok((observed.writer_epoch, owns_head))
    }

    /// The tenure this seat holds, for a caller acting at `epoch`, or `None` when the seat was opened at another one or on
    /// another database. [`Self::leased`] learned that epoch from the head that names this seat's own segment.
    fn held_tenure(&self, log: &DatabaseLog, epoch: u64) -> Option<crate::scoped_head::HeldTenure> {
        let opened = self.settlement_origin.get().map(|(origin, opened)| (*opened, origin.db == log.db));
        turn::tenure_holds(self.stand().segment.db() == &log.db, opened, epoch)
            .then(|| crate::scoped_head::HeldTenure::at(epoch, log.scoped_heads().is_some()))
    }

    /// Evidence that `observed` names a segment owned by this seat's tenure (the active segment or an in-place rolled
    /// segment installed by this seat), checking database, pool, writer key, writer node, and scoped epoch.
    pub fn owns_observed_head(
        &self, log: &DatabaseLog, observed: &crate::scoped_head::HeadObservation, epoch: u64,
    ) -> Option<crate::scoped_head::Named> {
        let (held, stand) = (self.held_tenure(log, epoch)?, self.stand());
        observed.names_tenure(&stand.segment, held, |_, id| stand.owns_segment(id))
    }

    /// Evidence that `observed` names this seat's exact active segment and tenure.
    pub fn matches_observed_head(
        &self, log: &DatabaseLog, observed: &crate::scoped_head::HeadObservation, epoch: u64,
    ) -> Option<crate::scoped_head::Named> {
        let (held, stand) = (self.held_tenure(log, epoch)?, self.stand());
        observed.names_segment(&stand.segment, held)
    }

    /// API-v1 §5.4: claims `[at, at + records.len())` on the capability and sends the batch without waiting for it, so
    /// several appends of this seat may be in flight; their outcomes return in position order. The [`VerifiedPending`]
    /// shares the capability until its outcome returns and cryptographically verifies the reply against the exact
    /// sending segment and pre-reply [`AppendExpectation`] before extending the head lease or sampling capacity.
    ///
    /// The records may be of any form, so only tests call this and [`Self::append`]. Production sends a
    /// [`SealedGroup`].
    ///
    /// Every refusal claims nothing:
    /// - `Busy` while a roll or a withdrawal holds the capability, while its pipeline is full, or while a member is too
    ///   far behind or the node's writers hold too much memory ([`Self::ready`] waits for room; a caller holding appends
    ///   in flight awaits those instead, since a roll waits for them);
    /// - `Expired` when the batch would outgrow the archive, or the segment's roll is due: [`Self::append`] rolls in
    ///   place and sends it again, once nothing is in flight;
    /// - `Malformed` when `records` is empty or exceeds Logkeeper's per-batch expectation limits;
    /// - `Fenced` once the capability was withdrawn, and every other pre-send refusal of `Writer::send`.
    #[cfg(any(test, feature = "test-fixtures"))]
    pub async fn send(
        &self,
        at: Lsn,
        records: Vec<Record>,
        kind: AppendKind,
        verifier: Arc<dyn EvidenceVerifier>,
    ) -> WriteResult<VerifiedPending> {
        let held = Arc::clone(&self.held).try_read_owned().map_err(|_| WriteError::Definite(Refusal::Busy))?;
        self.send_on(held, at, Claimed::raw(records), kind, None, verifier).await
    }

    /// One nonempty range from `append_group_ranges`. A gap or duplicate position
    /// is refused before claiming, even for direct callers.
    pub async fn send_group(
        &self,
        group: SealedGroup<'_>,
        kind: AppendKind,
        max_wall_us: Option<i64>,
        verifier: Arc<dyn EvidenceVerifier>,
    ) -> WriteResult<VerifiedPending> {
        let held = Arc::clone(&self.held).try_read_owned().map_err(|_| WriteError::Definite(Refusal::Busy))?;
        self.send_group_on_held(held, None, group, kind, max_wall_us, verifier).await
    }

    /// Like [`Self::send_group`], refusing `Definite(Expired)` before claiming if the seat's
    /// active segment rolled away from `expected_segment` since preparation or reservation.
    pub async fn send_group_for_segment(
        &self,
        expected_segment: SegmentId,
        group: SealedGroup<'_>,
        kind: AppendKind,
        max_wall_us: Option<i64>,
        verifier: Arc<dyn EvidenceVerifier>,
    ) -> WriteResult<VerifiedPending> {
        let held = Arc::clone(&self.held).try_read_owned().map_err(|_| WriteError::Definite(Refusal::Busy))?;
        self.send_group_on_held(held, Some(expected_segment), group, kind, max_wall_us, verifier).await
    }

    async fn send_group_on_held(
        &self,
        held: OwnedRwLockReadGuard<Option<Box<dyn Writer>>>,
        expected_segment: Option<SegmentId>,
        group: SealedGroup<'_>,
        kind: AppendKind,
        max_wall_us: Option<i64>,
        verifier: Arc<dyn EvidenceVerifier>,
    ) -> WriteResult<VerifiedPending> {
        if let Some(expected_segment) = expected_segment {
            let writer = held.as_ref().ok_or(WriteError::Definite(Refusal::Fenced))?;
            if writer.segment().id != expected_segment {
                return Err(WriteError::Definite(Refusal::Expired));
            }
        }
        let (at, records) = group.claim()
            .ok_or(WriteError::Definite(Refusal::Malformed))?;
        self.send_on(held, at, records, kind, max_wall_us, verifier).await
    }

    /// Resolves once [`Self::send`] would not refuse `Busy`: no roll or withdrawal holds the capability and its pipeline
    /// has room. A withdrawn seat is ready at once; its sends refuse `Fenced`. The wait holds up no roll and no
    /// withdrawal ([`Self::roomy`]).
    pub async fn ready(&self) {
        drop(self.roomy().await);
    }

    /// A share of the capability once its pipeline has room, or at once when the seat is withdrawn. Logkeeper sets no
    /// limit on a wait for the memory that the node's writers share. So this gives its share up when the capability is
    /// asked for whole ([`Self::exclusive`]), and then waits behind that request.
    async fn roomy(&self) -> OwnedRwLockReadGuard<Option<Box<dyn Writer>>> {
        loop {
            // Listened for before the share is taken, so no request that waits for this share is missed.
            let mut asked = std::pin::pin!(self.asked.notified());
            asked.as_mut().enable();
            let held = Arc::clone(&self.held).read_owned().await;
            let Some(writer) = held.as_ref() else { return held };
            let room = tokio::select! {
                biased;
                () = self.wait_for_pipeline_room(writer.as_ref()) => true,
                () = asked => false,
            };
            if room {
                return held;
            }
        }
    }

    /// The whole capability, once every append in flight on it has returned. A caller that only waits for room gives
    /// its share up for this.
    async fn exclusive(&self) -> RwLockWriteGuard<'_, Option<Box<dyn Writer>>> {
        let mut whole = std::pin::pin!(self.held.write());
        std::future::poll_fn(|cx| {
            let held = whole.as_mut().poll(cx);
            // The request is queued by now, so whoever gives a share up here waits behind it.
            if held.is_pending() {
                self.asked.notify_waiters();
            }
            held
        }).await
    }

    async fn wait_for_pipeline_room(&self, writer: &dyn Writer) {
        if let Some(capacity) = &self.append_capacity {
            capacity.ready(&self.pipeline_occupancy).await;
        }
        writer.ready().await;
    }

    /// Waits for Logkeeper's room without waiting for the capability or RTDB's adaptive limit.
    /// When RTDB's slots are full the caller must first observe the outcomes it is already holding. So it must when a
    /// roll or a withdrawal asks for the capability during the wait.
    pub async fn room(&self) -> bool {
        let mut asked = std::pin::pin!(self.asked.notified());
        asked.as_mut().enable();
        let Ok(held) = Arc::clone(&self.held).try_read_owned() else { return false };
        if self.append_capacity.as_ref().is_some_and(|capacity| !capacity.has_room(&self.pipeline_occupancy)) {
            return false;
        }
        let Some(writer) = held.as_ref() else { return true };
        tokio::select! {
            biased;
            () = writer.ready() => true,
            () = asked => false,
        }
    }

    /// One append with nothing of the caller's in flight: [`Self::send`] once the capability is free and has room, then
    /// its verified outcome. A definite `Expired`, from the send or its pending outcome, means no keeper holds the batch
    /// (API-v1 §5.2). Only an unframed Logkeeper record can be retried on a successor.
    /// A sealed RTDB frame requires a new decision and a new seal.
    /// An unknown or unverified outcome is settled by the recovered end and the caller's keyed retry.
    #[cfg(any(test, feature = "test-fixtures"))]
    pub async fn append(
        &self,
        at: Lsn,
        records: Vec<Record>,
        kind: AppendKind,
        verifier: Arc<dyn EvidenceVerifier>,
    ) -> Result<VerifiedAppend, VerifiedAppendError> {
        self.append_with_ceiling(at, Claimed::raw(records), kind, None, verifier).await
    }

    #[cfg(any(test, feature = "test-fixtures"))]
    pub(crate) async fn append_with_ceiling(
        &self,
        at: Lsn,
        records: Claimed,
        kind: AppendKind,
        max_wall_us: Option<i64>,
        verifier: Arc<dyn EvidenceVerifier>,
    ) -> Result<VerifiedAppend, VerifiedAppendError> {
        let (stand, result) = self.append_with_ceiling_stand(at, records, kind, max_wall_us, verifier).await;
        if let Ok(reply) = &result {
            stand.observed_reply(reply.packet().expectation());
        }
        result
    }

    pub(crate) async fn append_with_ceiling_stand(
        &self,
        at: Lsn,
        records: Claimed,
        kind: AppendKind,
        max_wall_us: Option<i64>,
        verifier: Arc<dyn EvidenceVerifier>,
    ) -> (Arc<Stand>, Result<VerifiedAppend, VerifiedAppendError>) {
        let (sent_stand, outcome) = self.send_waiting_stand(at, &records, kind, max_wall_us, Arc::clone(&verifier)).await;
        let outcome = match outcome {
            Ok(pending) => pending.outcome.await,
            Err(error) => Err(VerifiedAppendError::Write(error)),
        };
        let expired = matches!(outcome, Err(VerifiedAppendError::Write(WriteError::Definite(Refusal::Expired))));
        let bound = expired && records.iter()
            .any(|record| crate::segment_log::commitment::StoredFrame::bound_segment(&record.bytes).is_some());
        if !resends(expired, bound) { return (sent_stand, outcome); }
        if self.roll(sent_stand.segment.id, None).await.is_err() {
            return (sent_stand, Err(VerifiedAppendError::Write(WriteError::Definite(Refusal::Expired))));
        }
        let (rolled_stand, retry) = self.send_waiting_stand(at, &records, kind, max_wall_us, verifier).await;
        let outcome = match retry {
            Ok(pending) => pending.outcome.await,
            Err(error) => Err(VerifiedAppendError::Write(error)),
        };
        (rolled_stand, outcome)
    }

    async fn send_waiting_stand(
        &self,
        at: Lsn,
        records: &Claimed,
        kind: AppendKind,
        max_wall_us: Option<i64>,
        verifier: Arc<dyn EvidenceVerifier>,
    ) -> (Arc<Stand>, WriteResult<VerifiedPending>) {
        loop {
            let held = self.roomy().await;
            let stand = self.stand();
            if held.is_none() { return (stand, Err(WriteError::Definite(Refusal::Fenced))) }
            match self.send_on(held, at, records.clone(), kind, max_wall_us, Arc::clone(&verifier)).await {
                Err(WriteError::Definite(Refusal::Busy)) => {}
                Ok(pending) => {
                    let sent_stand = Arc::clone(pending.stand());
                    return (sent_stand, Ok(pending));
                }
                Err(error) => return (stand, Err(error)),
            }
        }
    }

    /// Sends on the capability `held` shares; the [`VerifiedPending`] keeps it shared until the reply is verified or
    /// fails, marking the stand unknown before releasing `held` on any rejected, wrong-end, unbound, or cancelled send.
    async fn send_on(
        &self,
        held: OwnedRwLockReadGuard<Option<Box<dyn Writer>>>,
        at: Lsn,
        records: Claimed,
        kind: AppendKind,
        max_wall_us: Option<i64>,
        verifier: Arc<dyn EvidenceVerifier>,
    ) -> WriteResult<VerifiedPending> {
        let writer = held.as_ref().ok_or(WriteError::Definite(Refusal::Fenced))?;
        if records.is_empty() {
            return Err(WriteError::Definite(Refusal::Malformed));
        }
        let records = records.into_records();
        let sent_segment = writer.segment().clone();
        for record in &records {
            if let Some(segment) = crate::segment_log::commitment::StoredFrame::bound_segment(&record.bytes) {
                let segment = segment.map_err(|_| WriteError::Definite(Refusal::Corrupted))?;
                if !turn::frame_fits(Some(segment.0), sent_segment.id.0) {
                    return Err(WriteError::Definite(Refusal::Expired));
                }
            }
        }
        if turn::outgrows(at.0, sent_segment.genesis.base.0, records.len() as u64, self.archive_limit) {
            return Err(WriteError::Definite(Refusal::Expired));
        }
        if !self.is_registered() {
            return Err(WriteError::Definite(Refusal::Fenced));
        }
        let caller_expected = AppendExpectation::for_records(sent_segment.id, at, &records, max_wall_us)
            .ok_or(WriteError::Definite(Refusal::Malformed))?;
        let stand = self.stand();
        if stand.segment.id != sent_segment.id {
            return Err(WriteError::Definite(Refusal::Fenced));
        }
        let cell = sent_segment.db().cell.clone();
        let authority = self.cell_write_fence.clone();
        if let Some(authority) = &authority {
            observed(&stand, authority.check(&cell).await.map_err(WriteError::Definite))?;
        }
        match stand.standing(self.is_withdrawn()) {
            Standing::Open => {}
            Standing::Fenced => return Err(Refusal::Fenced.into()),
            Standing::Doubtful => return Err(WriteError::unknown(UnknownCause::Append)),
        }
        let submits = seat_w32_step::counted_submits(matches!(kind, AppendKind::Submits), records.len());
        let bytes = seat_w32_step::claimed_bytes(
            records.iter().map(|record| record.bytes.len() as u64).fold(0u64, u64::saturating_add));
        let round = self.append_capacity.as_ref().map(|capacity| {
            capacity.claim(&self.pipeline_occupancy, bytes)
                .map(|round| (Arc::clone(capacity), round))
                .ok_or(WriteError::Definite(Refusal::Busy))
        }).transpose()?;
        let database = self.demand_database(&stand);
        let mut sending = Sending::begin(&self.owed);
        let start = self.lease_clock.as_ref().map_or_else(LeaseStart::none, |judge| judge.clock.start());
        let outcome = observed(&stand, writer.append_with_ceiling(at, records, max_wall_us, start));
        if let (Some((capacity, round)), Err(WriteError::Unknown(_))) = (&round, &outcome) {
            capacity.unknown(round);
        }
        if matches!(&outcome, Err(WriteError::Definite(Refusal::KeyUnavailable))) {
            stand.mark_key_refused();
        }
        if matches!(&outcome, Err(WriteError::Unknown(_))) {
            stand.mark_unknown_claim(caller_expected);
        }
        if let Err(error) = &outcome { sending.judge(reply_of(error)); }
        let mut pending = outcome?;
        let Some(bound) = caller_expected.refine(&pending.expectation()) else {
            stand.mark_unknown_claim(caller_expected);
            if let Some((capacity, round)) = round {
                capacity.unknown(&round);
            }
            drop(pending);
            drop(sending);
            drop(held);
            return Ok(VerifiedPending {
                expected: caller_expected,
                stand,
                outcome: Box::pin(std::future::ready(Err(VerifiedAppendError::ExpectationMismatch))),
            });
        };
        let withdrawn = Arc::clone(&self.withdrawn);
        // Raw Seat callers can also use a bound seat. Once bound, only its
        // original trust anchors may turn a reply into a verified claim.
        let verifier = self.settlement_origin.get()
            .map_or(verifier, |(origin, _)| Arc::clone(&origin.verifier));
        // The clock reading this very append took. No reading taken later can support its lease.
        let lease = pending.take_lease();
        let pending_stand = Arc::clone(&stand);
        let mut guard = InFlightGuard::new(Arc::clone(&stand), held, sending, bound);
        Ok(VerifiedPending {
            expected: bound,
            stand: pending_stand,
            outcome: Box::pin(async move {
                let raw = observed(&stand, pending.await);
                if let Err(WriteError::Unknown(_)) = &raw {
                    stand.mark_unknown_claim(bound);
                }
                let verified = match raw {
                    Ok(appended) => match appended.verify(&sent_segment, &bound, verifier.as_ref()) {
                        Ok(verified) => {
                            guard.claim = verified.packet().expectation();
                            stand.retain_verified(guard.claim);
                            stand.keep_votes(&verified);
                            guard.sending.judge(Reply::Stored(guard.claim.last().0));
                            guard.release_hold();
                            let cell_holds = match authority {
                                Some(authority) => observed(&stand, authority.check(&cell).await.map_err(WriteError::Definite)).is_ok(),
                                None => true,
                            };
                            if turn::told(Answer::Done, true, cell_holds) == Told::Stored {
                                Ok(verified)
                            } else {
                                stand.mark_unknown();
                                Err(VerifiedAppendError::Write(WriteError::unknown(UnknownCause::Append)))
                            }
                        }
                        Err(error) => {
                            stand.mark_unknown_claim(bound);
                            guard.release_hold();
                            Err(VerifiedAppendError::InvalidAck(error))
                        }
                    },
                    Err(error) => {
                        guard.sending.judge(reply_of(&error));
                        guard.release_hold();
                        Err(VerifiedAppendError::Write(error))
                    }
                };
                guard.settle();
                let told = match &verified {
                    Ok(_) => Told::Stored,
                    Err(VerifiedAppendError::Write(error)) => turn::told(answer_of(error), false, true),
                    // A quorum answered, and its reply is not that of this packet.
                    Err(VerifiedAppendError::ExpectationMismatch | VerifiedAppendError::InvalidAck(_)) =>
                        turn::told(Answer::Done, false, true),
                };
                if let Some((capacity, round)) = round {
                    match told {
                        Told::Stored => capacity.acknowledge(&round, database, submits),
                        Told::NotStored => {}
                        Told::Unknown => capacity.unknown(&round),
                    }
                }
                if let Ok(acknowledged) = &verified
                    && turn::extends_lease(told, stand.standing(withdrawn.load(Ordering::Acquire)))
                    && let Some(next) = lease.and_then(|lease| lease.acknowledged(acknowledged))
                {
                    let mut last = lock(&stand.head_lease);
                    *last = Some(HeadLease::latest(last.take(), next));
                }
                verified
            }),
        })
    }

    pub async fn checkpoint(&self, through: Lsn, root: Digest32, last_masking: Lsn) -> ReadResult<Checkpoint> {
        let held = self.held.read().await;
        let checkpoint = held.as_ref().ok_or(Refusal::Fenced)?.checkpoint(through, root, last_masking);
        self.observed(checkpoint.map_err(WriteError::Definite)).map_err(definite)
    }

    /// The capability's segment writer key lent for writer-tenure statements (`Writer::tenure_signer`), with the
    /// keeper-authenticated evidence of the same segment's tenure (its header, writer binding and the members' signed
    /// positions from `Writer::stamps`). Both are read under one hold of the capability, so no roll moves either to
    /// another segment; evidence that does not yet hold a position proves no tenure for it.
    pub async fn tenure(&self) -> ReadResult<(TenureSigner, TenureEvidence)> {
        let held = self.held.read().await;
        let writer = held.as_ref().ok_or(Refusal::Fenced)?;
        let signer = self.observed(writer.tenure_signer().map_err(WriteError::Definite)).map_err(definite)?;
        let stamps = writer.stamps().await?;
        Ok((signer, TenureEvidence::of(writer.segment(), stamps)))
    }

    pub async fn committed_seal(&self, through: Lsn) -> ReadResult<BatchSeal> {
        let held = self.held.read().await;
        let seal = held.as_ref().ok_or(Refusal::Fenced)?.committed_seal(through);
        self.observed(seal.map_err(WriteError::Definite)).map_err(definite)
    }

    /// The capability's fresh seal of the batch holding `at`, in its segment or a predecessor it sealed itself
    /// (`Writer::committed_seal_holding`).
    pub async fn committed_seal_holding(&self, at: Lsn) -> ReadResult<BatchSeal> {
        let held = self.held.read().await;
        let seal = held.as_ref().ok_or(Refusal::Fenced)?.committed_seal_holding(at);
        self.observed(seal.map_err(WriteError::Definite)).map_err(definite)
    }

    /// `outcome` of a call on the capability, observed on the current stand ([`observed`]). Called while the call's read
    /// of `held` is still held, so no roll has replaced the stand since.
    fn observed<T>(&self, outcome: WriteResult<T>) -> WriteResult<T> {
        observed(&self.stand(), outcome)
    }

    /// Whether the seat may roll in place: no call on its segment revealed loss of authority, and the
    /// keepers answer the segment unfenced. A seat answered `false` seals onward by teardown, never in place.
    /// A read that settled neither is its refusal, which is evidence of no fence and permits no roll.
    pub async fn unfenced(&self, reads: &dyn SegmentReads) -> ReadResult<bool> {
        let stand = self.stand();
        if stand.fence_seen() { return Ok(false); }
        let answer = reads.query(&stand.segment).await;
        let asked = match &answer {
            Ok(query) if !query.fenced => Asked::Open,
            Ok(_) | Err(Refusal::Fenced) => Asked::Fenced,
            Err(_) => Asked::Silent,
        };
        match unfenced(asked, stand.fence_seen()) {
            Unfenced::Yes => Ok(true),
            Unfenced::Over => {
                stand.mark_fenced();
                Ok(false)
            }
            Unfenced::No => Ok(false),
            Unfenced::Unknown => answer.map(|_| false),
        }
    }

    /// Whether the seat still holds its capability.
    pub async fn holds(&self) -> bool { self.held.read().await.is_some() }

    /// Whether the writer must roll: Logkeeper says so (a member fenced, expired or degraded the segment, or its
    /// lifetime or record count is reached), or the segment is within [`roll_lead`] of its lifetime. A writer being
    /// rolled or withdrawn, or withdrawn, needs no roll here.
    pub fn needs_reseal(&self) -> bool {
        let Ok(held) = self.held.try_read() else { return false };
        held.as_ref().is_some_and(|writer| {
            turn::must_leave(self.stand().standing(false), writer.needs_reseal())
                || Instant::from_std((self.runtime_now)()) >= self.roll_due()
        })
    }

    /// Whether the writer must roll whatever it has in flight: Logkeeper says so, or a call revealed a fence or an unknown
    /// append outcome. Only the [`roll_lead`] before the segment's lifetime is not forced.
    pub fn reseal_forced(&self) -> bool {
        let Ok(held) = self.held.try_read() else { return false };
        held.as_ref().is_some_and(|writer| {
            turn::must_leave(self.stand().standing(false), writer.needs_reseal())
                || rtdb_effects::buggify!("log.seat.force_reseal_due", 30_000)
        })
    }

    /// Whether too few members of this segment last answered that they have space for a quorum of new segments. It is
    /// advice from the latest append answers, so it is false on a fresh segment and stays as it was between appends.
    pub fn crowded(&self) -> bool {
        self.held.try_read().is_ok_and(|held| held.as_ref().is_some_and(|writer| writer.crowded()))
    }

    /// When [`Self::needs_reseal`] turns true by the segment's age alone: one [`roll_lead`] before its lifetime. It is on
    /// the scheduling clock, which stops during a host suspend, so it only decides when a roll starts early. The
    /// lifetime itself ends on Logkeeper's writer, whose `needs_reseal` and appends count the suspend.
    pub fn roll_due(&self) -> Instant {
        Instant::from_std(self.stand().installed + self.lifetime.saturating_sub(roll_lead(self.lifetime)))
    }

    /// Rolls the capability off `from` onto a fresh segment and `K_S` in place, once every call in flight on it has
    /// returned: `Writer::reseal`, the head CAS of every roll, with the fresh `K_S` written before it. The seat, its
    /// epoch and its tail stay, with `from` joining the tail. Answers the end of `from` the roll's fence recovered.
    /// A seat that already writes past `from` rolls nothing and answers the end its earlier roll recovered.
    ///
    /// A refusal decided before any fence leaves the capability writing `from`. Any other failure leaves the seat
    /// without one, as a withdrawal does, and the head names `from` or a segment no writer here holds, which the next
    /// wake seals onward.
    /// A caller rolls only an [`unfenced`](Self::unfenced) seat in place; the append path's `Expired` is that evidence
    /// itself, since a batch any member answered `Fenced` is refused `Fenced`.
    /// A fence can still land between that check and this roll, and then both seals CAS the head from the same version,
    /// each with its own certificate of `from` whose recovered end may differ only by unacknowledged positions: one
    /// installs, and its end holds every acknowledged append. Logkeeper may reprepare across annex-only changes for
    /// up to `MAX_RESEAL_ATTEMPTS` envelopes. A roll displaced by a different seal marks the segment fenced and tears
    /// down the writer. `Fenced` and `Unknown` answers to a call that drained after the
    /// check refuse the ordinary roll. The caller settles `Unknown` with [`Self::recover_append`].
    pub async fn roll(&self, from: SegmentId, checkpoint: Option<Checkpoint>) -> Result<Lsn, RecoveryError> {
        self.roll_onward(from, checkpoint).await.map(|end| Lsn(end.end()))
    }

    /// [`Self::roll`] with the end the next segment's genesis names as evidence, for a caller that settles on it.
    pub async fn roll_onward(&self, from: SegmentId, checkpoint: Option<Checkpoint>) -> Result<SettledEnd, RecoveryError> {
        self.roll_from(from, checkpoint).await.map(|end| self.settled_end(from, end))
    }

    /// The end of `segment` that Logkeeper settled for this seat. A quorum round that holds it has members that signed open
    /// positions at or past the writer's newest batch, so every append whose outcome was unknown lies at or below it. After a
    /// roll it is the end the next segment's genesis names, which the fence of `segment` recovered.
    fn settled_end(&self, segment: SegmentId, end: Lsn) -> SettledEnd {
        SettledEnd::settled(DatabaseId::from_uuid(crate::log_address::database(self.stand().segment.db())), segment.0, end.0)
    }

    async fn roll_from(&self, from: SegmentId, checkpoint: Option<Checkpoint>) -> Result<Lsn, RecoveryError> {
        if rtdb_effects::buggify!("log.seat.yield_before_roll", 150_000) {
            rtdb_effects::yield_now().await;
        }
        let mut held = self.exclusive().await;
        let stand = self.stand();
        // Every call on `from` has drained under this lock, so a `Fenced` or `Unknown` answer that came back after the
        // caller's `unfenced` check is seen here, and refuses the roll in place.
        if stand.segment.id != from {
            return stand.prior_roll(from).map_err(RecoveryError::Write);
        }
        match stand.standing(false) {
            Standing::Open => {}
            Standing::Fenced => return Err(Refusal::Fenced.into()),
            Standing::Doubtful => return Err(WriteError::unknown(UnknownCause::Append).into()),
        }
        if let Some(authority) = &self.cell_write_fence {
            observed(&stand, authority.check(&stand.segment.db().cell).await.map_err(WriteError::Definite))?;
        }
        let claims = stand.retained_claims();
        let origin = self.settlement_origin.get();
        if seat_w32_step::leaves_claims_unsettled(origin.is_some(), claims.len()) {
            return Err(Refusal::Busy.into());
        }
        self.store_votes(&stand).await;
        let writer = held.take().ok_or(WriteError::Definite(Refusal::Fenced))?;
        let mut guard = RollGuard(Some((&stand, &claims)));
        let result = match writer.reseal(checkpoint).await {
            Ok(fresh) => match origin {
                Some((log, epoch)) => self.install_settled(log, *epoch, &mut held, &stand, fresh, &claims).await,
                None => self.install_rolled(&mut held, &stand, fresh, Vec::new(), None).await.map_err(RecoveryError::Write),
            },
            Err(failed) => {
                *held = failed.writer;
                if held.is_none() {
                    stand.mark_fenced();
                    self.withdrawn.store(true, Ordering::Release);
                }
                self.observed(Err(failed.error)).map_err(RecoveryError::Write)
            }
        };
        if seat_w32_step::roll_concluded(held.is_some(), stand.fence_seen()) {
            guard.0 = None;
        }
        result
    }

    /// SL′: settles the unacknowledged appends of `from`, live first ([`Self::settle_live`]): when a quorum holds every
    /// batch the writer sent, the writer resumes on `from` without a fence ([`Recovered::Resumed`]). Otherwise, once
    /// keeper-witnessed time passes the wait the first `Undecided` round set, or at once when the live path cannot
    /// decide, it settles them at the end recovered by fencing `from` ([`Recovered::Rolled`]).
    /// The head CAS preserves `epoch`. An ambiguous reseal can consume the capability, so recover it from the observed
    /// head if that head still belongs to this epoch. The CAS uses that observation and rejects a different head.
    /// The recovered end must agree with each unknown claim's settlement by request identity
    /// ([`Stand::retained_claims`], [`Self::install_settled`]). A contradiction withdraws the seat.
    /// A failed packet read leaves the claim open and carries its refusal in [`RecoveryError::Settlement`].
    pub async fn recover_append(&self, log: &DatabaseLog, from: SegmentId, epoch: u64) -> Result<Option<Recovered>, RecoveryError> {
        let log = self.bind_origin(log, epoch)?;
        log.check_cell_writer().await?;
        let mut held = self.exclusive().await;
        let stand = self.stand();
        let standing = stand.standing(self.is_withdrawn());
        if standing == Standing::Fenced {
            return Err(Refusal::Fenced.into());
        }
        if stand.segment.id != from {
            self.require_live_authority(log, &stand, &stand.segment, epoch).await?;
            let end = self.stand().prior_roll(from)?;
            return Ok(Some(Recovered::Rolled { end: self.settled_end(from, end) }));
        }
        if standing == Standing::Open {
            return Ok(None);
        }
        let claims = stand.retained_claims();
        if let LivePath::Resumed(through) = self.settle_live(log, &mut held, &stand, epoch, &claims).await? {
            return self.publish_resumed_stand(through).map_err(RecoveryError::Write);
        }
        self.recover_via_reseal(log, &mut held, &stand, epoch, from, &claims).await
    }

    fn publish_resumed_stand(&self, through: SettledEnd) -> WriteResult<Option<Recovered>> {
        lock(&self.owed).settle(through.end());
        let mut published = lock(&self.stand);
        if published.fence_seen() { return Err(Refusal::Fenced.into()); }
        *published = Arc::new(published.resumed());
        Ok(Some(Recovered::Resumed { through }))
    }

    async fn pause_or_observed(
        &self, log: &DatabaseLog, stand: &Stand, backoff: &mut crate::retry::Backoff, error: WriteError,
    ) -> WriteResult<()> {
        if backoff.pause(log.monotonic.as_ref()).await { Ok(()) } else { observed(stand, Err(error)) }
    }

    async fn recover_via_reseal(
        &self, log: &DatabaseLog, held: &mut Option<Box<dyn Writer>>, stand: &Arc<Stand>, epoch: u64,
        from: SegmentId, claims: &[RetainedClaim],
    ) -> Result<Option<Recovered>, RecoveryError> {
        self.store_votes(&stand).await;
        let mut backoff = crate::retry::Backoff::new();
        while let Some(writer) = held.take() {
            let resealed = writer.reseal(None).await;
            match resealed {
                Ok(fresh) => {
                    let end = self.install_settled(log, epoch, held, stand, fresh, claims).await?;
                    return Ok(Some(Recovered::Rolled { end: self.settled_end(from, end) }));
                }
                Err(failed) => {
                    *held = failed.writer;
                    match turn::after_reseal(answer_of(&failed.error), held.is_some()) {
                        Onward::Again => self.pause_or_observed(log, stand, &mut backoff, failed.error).await?,
                        Onward::ReadHead => break,
                        Onward::Stop => return observed(&stand, Err(failed.error)).map_err(RecoveryError::Write),
                        Onward::StopFenced => {
                            stand.mark_fenced();
                            return observed(&stand, Err(failed.error)).map_err(RecoveryError::Write);
                        }
                    }
                }
            }
        }
        log.scoped_heads().ok_or(Refusal::Fenced)?;
        self.recover_via_head(log, held, stand, epoch, from, claims).await
    }

    fn select_recovery_head(
        &self, log: &DatabaseLog, stand: &Stand, from: SegmentId, epoch: u64,
        observed: &crate::scoped_head::HeadObservation,
    ) -> WriteResult<(SegmentId, bool)> {
        let mut rolled = lock(&self.unpublished_successors);
        let tip = rolled.last().unwrap_or(&stand.segment);
        let named = self.held_tenure(log, epoch).and_then(|held| {
            observed.names_tenure(&stand.segment, held, |genesis, id| {
                let predecessor = match &genesis.predecessor {
                    logkeeper_contract::Predecessor::Segment { id, .. } => Some(id.0),
                    _ => None,
                };
                turn::follows_tip(*genesis == tip.genesis, id.0, from.0, tip.id.0, predecessor)
            })
        });
        let (Some(_), Head::Hot { segment, genesis, .. }) = (named, &observed.head.value) else {
            stand.mark_fenced();
            return Err(Refusal::HeadMoved { current: Box::new(observed.head.clone()) }.into());
        };
        if *genesis != tip.genesis { rolled.push(SegmentRef::new(genesis.clone())); }
        Ok((*segment, rolled.is_empty()))
    }

    async fn continue_recovery_seal_error(
        &self, log: &DatabaseLog, stand: &Stand, first_roll: bool, error: WriteError,
        backoff: &mut crate::retry::Backoff,
    ) -> WriteResult<()> {
        let unsettled = seat_w32_step::seal_unsettled(
            first_roll, matches!(&error, WriteError::Unknown(Unknown { cause: UnknownCause::Keepers })));
        let judged = matches!(&error, WriteError::Definite(Refusal::JudgeRefused { .. }));
        match turn::after_seal(answer_of(&error), judged, unsettled) {
            Onward::Again => if backoff.pause(log.monotonic.as_ref()).await { Ok(()) } else { self.observed(Err(error)) },
            Onward::StopFenced => { stand.mark_fenced(); Err(error) }
            Onward::ReadHead | Onward::Stop => self.observed(Err(error)),
        }
    }

    async fn observe_recovery_head(
        &self, log: &DatabaseLog, backoff: &mut crate::retry::Backoff,
    ) -> WriteResult<Option<crate::scoped_head::HeadObservation>> {
        match log.observe_head().await {
            Ok(observed) => Ok(Some(observed)),
            Err(error @ (Refusal::Unreachable | Refusal::Busy)) => {
                if backoff.pause(log.monotonic.as_ref()).await { Ok(None) } else { self.observed(Err(error.into())) }
            }
            Err(error) => self.observed(Err(error.into())),
        }
    }

    async fn recover_via_head(
        &self, log: &DatabaseLog, held: &mut Option<Box<dyn Writer>>, stand: &Stand, epoch: u64,
        from: SegmentId, claims: &[RetainedClaim],
    ) -> Result<Option<Recovered>, RecoveryError> {
        log.scoped_heads().ok_or(Refusal::Fenced)?;
        let mut backoff = crate::retry::Backoff::new();
        loop {
            let Some(observed) = self.observe_recovery_head(log, &mut backoff).await? else { continue; };
            let (segment, first_roll) = self.select_recovery_head(log, stand, from, epoch, &observed)?;
            match log.seal_roll(observed.head.version, segment).await {
                Ok(Sealed::Hot { writer, .. }) => {
                    let end = self.install_settled(log, epoch, held, stand, writer, claims).await?;
                    return Ok(Some(Recovered::Rolled { end: self.settled_end(from, end) }));
                }
                Ok(Sealed::Settled(_)) => return Err(Refusal::Corrupted.into()),
                Err(error) => self.continue_recovery_seal_error(log, stand, first_roll, error, &mut backoff).await?,
            }
        }
    }

    /// Keep the original opening and claims across failed settlement reads.
    /// On a roll the armed guard also restores any concurrently read reply.
    async fn confirm_claims(
        &self, log: &DatabaseLog, held: &mut Option<Box<dyn Writer>>, stand: &Stand,
        claims: &[RetainedClaim], evidence: RecoveryEvidence<'_>,
    ) -> Result<bool, RecoveryError> {
        let agreed = settlement_agrees(log, stand, claims, evidence).await;
        if let Err(RecoveryError::Settlement(refusal)) = &agreed && settlement_stops_writer(refusal) {
            held.take();
            self.withdrawn.store(true, Ordering::Release);
        }
        agreed
    }

    async fn check_live_resumed(
        &self, log: &DatabaseLog, held: &mut Option<Box<dyn Writer>>, stand: &Stand, epoch: u64,
        claims: &[RetainedClaim], quorum: logkeeper_contract::HeldRound,
    ) -> Result<LivePath, RecoveryError> {
        let through = self.settled_end(quorum.segment(), quorum.last());
        self.require_live_authority(log, stand, &stand.segment, epoch).await?;
        let agreed = quorum.segment() == stand.segment.id
            && self.confirm_claims(log, held, stand, claims, RecoveryEvidence::Live(quorum.last())).await?;
        if !crate::seat_step::live_resumption_valid(quorum.segment() == stand.segment.id, agreed) {
            held.take();
            self.stand().mark_fenced();
            self.withdrawn.store(true, Ordering::Release);
            return Err(Refusal::Corrupted.into());
        }
        self.require_live_authority(log, stand, &stand.segment, epoch).await?;
        Ok(LivePath::Resumed(through))
    }

    fn judge_live_undecided(stand: &Stand, now: crate::time::Witnessed) -> bool {
        let mut undecided = lock(&stand.undecided);
        let (overflow, past) = match *undecided {
            Some(deadline) => (false, deadline.judge(now) == crate::DeadlineVerdict::Past),
            None => match crate::time::WitnessedDeadline::after(now, UNDECIDED_WAIT) {
                Ok(deadline) => {
                    *undecided = Some(deadline);
                    (false, deadline.judge(now) == crate::DeadlineVerdict::Past)
                }
                Err(_) => (true, false),
            },
        };
        crate::seat_step::live_wait_fences(overflow, past)
    }

    fn handle_live_error(&self, held: &mut Option<Box<dyn Writer>>, stand: &Stand, error: WriteError) -> WriteResult<Option<LivePath>> {
        let waiting = lock(&stand.undecided).is_some();
        match turn::after_live_error(answer_of(&error), waiting) {
            Live::Withdraw => {
                held.take();
                self.stand().mark_fenced();
                self.withdrawn.store(true, Ordering::Release);
                Err(Refusal::Corrupted.into())
            }
            Live::Wait => Ok(None),
            Live::Fence => Ok(Some(LivePath::Fence)),
        }
    }

    /// The live path of [`Self::recover_append`], with `held` locked for writing and `stand` unknown.
    async fn settle_live(
        &self, log: &DatabaseLog, held: &mut Option<Box<dyn Writer>>, stand: &Stand, epoch: u64,
        claims: &[RetainedClaim],
    ) -> Result<LivePath, RecoveryError> {
        let mut pacing = crate::retry::Backoff::new();
        loop {
            let Some(writer) = held.as_ref() else { return Ok(LivePath::Fence) };
            let timer = logkeeper_contract::effects::RoundTimer::start(log.monotonic.as_ref()).map_err(crate::time::unwitnessed);
            match writer.settle_live().await {
                Ok(LiveSettlement::Resumed { held: quorum }) => {
                    return self.check_live_resumed(log, held, stand, epoch, claims, quorum).await;
                }
                Ok(LiveSettlement::Undecided { round }) => {
                    if let Ok(now) = timer.and_then(|timer| log.witness_settle_round(&stand.segment, &round, timer))
                        && Self::judge_live_undecided(stand, now)
                    {
                        return Ok(LivePath::Fence);
                    }
                }
                Err(error) => if let Some(path) = self.handle_live_error(held, stand, error)? { return Ok(path); },
            }
            if !pacing.pause(log.monotonic.as_ref()).await { return Err(Refusal::Unreachable.into()); }
        }
    }

    /// The authority a live resumption re-checks once its settlement answered, since no head CAS happens on that path:
    /// the cell's writer fence, the seat's own cell-write fence, and a head naming `stand`'s segment at `epoch` with
    /// this writer's pool, key and node. A head another writer took marks the stand fenced.
    async fn require_live_authority(&self, log: &DatabaseLog, stand: &Stand, segment: &SegmentRef, epoch: u64) -> WriteResult<()> {
        log.check_cell_writer().await?;
        if let Some(authority) = &self.cell_write_fence {
            observed(stand, authority.check(&stand.segment.db().cell).await.map_err(WriteError::Definite))?;
        }
        let observed = log.observe_head().await?;
        let named = self.held_tenure(log, epoch).and_then(|held| observed.names_segment(segment, held));
        if !holds_head(named.is_some(), stand.fence_seen(), self.is_withdrawn()) {
            stand.mark_fenced();
            return Err(Refusal::HeadMoved { current: Box::new(observed.into_head()) }.into());
        }
        Ok(())
    }

    /// Keep the unknown opening and every intervening edge until all packet reads finish.
    /// Cancellation before publication drops the new capability but cannot expose it.
    async fn install_settled(
        &self, log: &DatabaseLog, epoch: u64, held: &mut Option<Box<dyn Writer>>, stand: &Stand, fresh: Box<dyn Writer>,
        claims: &[RetainedClaim],
    ) -> Result<Lsn, RecoveryError> {
        // The capability write lock serializes extensions. Never hold the path mutex across I/O.
        let intervening = lock(&self.unpublished_successors).clone();
        let cut = logkeeper_contract::InstalledCut::from_writer(
            &stand.segment, &intervening, fresh.as_ref(), log.verifier.as_ref(),
        );
        let end = match cut {
            Ok(cut) => {
                // A retry can observe a later head. Record the exact edge now, before
                // losing the only capability that names it to a cancelled packet read.
                lock(&self.unpublished_successors).push(fresh.segment().clone());
                let end = cut.end();
                self.confirm_claims(log, held, stand, claims, RecoveryEvidence::Rolled(cut)).await?.then_some(end)
            }
            Err(_) => None,
        };
        let Some(end) = end else {
            stand.mark_fenced();
            self.withdrawn.store(true, Ordering::Release);
            return Err(Refusal::Corrupted.into());
        };
        self.require_live_authority(log, stand, fresh.segment(), epoch).await?;
        self.install_rolled(held, stand, fresh, intervening, Some((log, epoch, end))).await.map_err(RecoveryError::Write)
    }

    async fn install_rolled(
        &self, held: &mut Option<Box<dyn Writer>>, stand: &Stand, fresh: Box<dyn Writer>, intervening: Vec<SegmentRef>,
        origin: Option<(&DatabaseLog, u64, Lsn)>,
    ) -> WriteResult<Lsn> {
        let segment = fresh.segment().clone();
        if !Self::check_rolled_chain(stand, &segment, &intervening, origin.is_some()) {
            stand.mark_fenced();
            self.withdrawn.store(true, Ordering::Release);
            return Err(Refusal::Corrupted.into());
        }
        let end = match origin {
            Some((_, _, end)) => end,
            None => {
                lock(&self.unpublished_successors).push(segment.clone());
                segment.genesis.predecessor_end()
            }
        };
        self.register_rolled_segment(stand, segment.clone(), origin).await?;
        if crate::seat_step::install_blocked(stand.fence_seen(), self.is_withdrawn()) {
            return Err(Refusal::Fenced.into());
        }
        self.publish_rolled_stand(held, fresh, segment, intervening, end);
        Ok(end)
    }

    fn check_rolled_chain(
        stand: &Stand, segment: &SegmentRef, intervening: &[SegmentRef], has_origin: bool,
    ) -> bool {
        let direct = matches!(&segment.genesis.predecessor,
            logkeeper_contract::Predecessor::Segment { id, .. } if *id == stand.segment.id);
        let same_writer = intervening.iter().chain(once(segment)).all(|step| {
            seat_w32_step::same_opener(
                step.genesis.db == stand.segment.genesis.db,
                step.genesis.writer == stand.segment.genesis.writer,
                step.genesis.writer_node == stand.segment.genesis.writer_node,
            )
        });
        turn::installs(has_origin, intervening.len(), direct, segment.consistent(), same_writer)
    }

    async fn register_rolled_segment(
        &self, stand: &Stand, segment: SegmentRef, origin: Option<(&DatabaseLog, u64, Lsn)>,
    ) -> WriteResult<()> {
        if let Some(registration) = &self.registration {
            let registrar = lock(registration).registrar.clone();
            if let Some(registrar) = registrar {
                if registrar.register(SegmentOpening::from(&segment)).await.is_err() {
                    stand.mark_fenced();
                    self.withdrawn.store(true, Ordering::Release);
                    return Err(Refusal::Fenced.into());
                }
                if let Some((log, epoch, _)) = origin {
                    self.require_live_authority(log, stand, &segment, epoch).await?;
                }
                lock(registration).acknowledged = Some((segment.id, registrar.binding()));
            }
        }
        Ok(())
    }

    fn publish_rolled_stand(
        &self, held: &mut Option<Box<dyn Writer>>, fresh: Box<dyn Writer>, segment: SegmentRef,
        intervening: Vec<SegmentRef>, end: Lsn,
    ) {
        lock(&self.owed).settle(end.0);
        let mut published = lock(&self.stand);
        let mut tail = published.tail.clone();
        tail.push(published.segment.clone());
        tail.extend(intervening.iter().cloned());
        let installed_head = Some(fresh.installed_head().clone());
        let mut own_segments = published.own_segments.clone();
        own_segments.insert(segment.id);
        own_segments.extend(intervening.iter().map(|seg| seg.id));
        *published = Arc::new(Stand::seated_with_owned(segment, installed_head, tail, own_segments, (self.runtime_now)()));
        *held = Some(fresh);
        lock(&self.unpublished_successors).clear();
    }

    /// Releases the settled prefix while keeping the successor evidence for every remaining segment.
    pub fn forget(&self, dropped: &[SegmentId]) {
        if dropped.is_empty() {
            return;
        }
        let mut published = lock(&self.stand);
        let count = turn::dropped_prefix(&published.tail, |segment| dropped.contains(&segment.id));
        if count != 0 {
            let mut kept = Stand::clone(&published);
            kept.tail.drain(..count);
            *published = Arc::new(kept);
        }
    }

    /// Stores the votes of the segment's last acknowledged append, for a caller about to fence the segment without taking
    /// the capability. The wait is bounded and a failure is not reported ([`crate::held_votes`]).
    pub async fn keep_votes(&self) { self.store_votes(&self.stand()).await; }

    async fn store_votes(&self, stand: &Stand) {
        let Some((log, _)) = self.settlement_origin.get() else { return };
        let kept = stand.latest_votes();
        if let Some(kept) = kept { log.keep_votes(&stand.segment, &kept).await; }
    }

    /// Takes the capability out for a reseal, once every call in flight has returned. `None` once withdrawn.
    pub async fn withdraw(&self) -> Option<Box<dyn Writer>> {
        let mut held = self.exclusive().await;
        self.withdrawn.store(true, Ordering::Release);
        self.stand().mark_fenced();
        // A cancelled wait leaves the capability in the withdrawn seat, for a second withdrawal to take.
        self.keep_votes().await;
        held.take()
    }

    /// Consumes this seat by value, marks its stand fenced, and yields its exclusive append
    /// capability once every call in flight has returned (Pass E item 5).
    pub async fn into_withdrawn(self) -> Option<Box<dyn Writer>> {
        self.withdraw().await
    }

    /// Consumes this seat by value for a writer handoff, fencing the stand and yielding the
    /// exclusive capability so no further append can be issued through this seat.
    pub async fn handoff(self) -> Option<Box<dyn Writer>> {
        self.into_withdrawn().await
    }
}

/// One nonempty append claimed on a [`Seat`] whose reply is verified against the exact sending segment
/// and pre-reply [`AppendExpectation`] before releasing [`VerifiedAppend`], extending the head lease,
/// or sampling [`AppendCapacity`].
///
/// Dropping a [`VerifiedPending`] before its outcome resolves marks the sending [`Stand`] unknown
/// before releasing the capability read guard so ordinary in-place rolls refuse and fenced recovery runs.
#[must_use = "dropping a VerifiedPending does not withdraw its append; await it to learn its outcome"]
pub struct VerifiedPending {
    expected: AppendExpectation,
    stand: Arc<Stand>,
    outcome: BoxFuture<'static, Result<VerifiedAppend, VerifiedAppendError>>,
}

impl VerifiedPending {
    pub const fn expectation(&self) -> AppendExpectation { self.expected }

    pub const fn segment(&self) -> SegmentId { self.expected.segment() }

    pub const fn at(&self) -> Lsn { self.expected.at() }

    pub const fn last(&self) -> Lsn { self.expected.last() }

    /// The exact [`Stand`] on which this append was claimed.
    pub fn stand(&self) -> &Arc<Stand> { &self.stand }

    /// The seated path transfers custody to ordered observation.
    pub(crate) fn poll_unobserved(&mut self, cx: &mut std::task::Context<'_>)
        -> std::task::Poll<Result<VerifiedAppend, VerifiedAppendError>>
    {
        self.outcome.as_mut().poll(cx)
    }
}

impl std::future::Future for VerifiedPending {
    type Output = Result<VerifiedAppend, VerifiedAppendError>;

    fn poll(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<Self::Output> {
        let result = self.poll_unobserved(cx);
        if let std::task::Poll::Ready(Ok(reply)) = &result {
            self.stand.observed_reply(reply.packet().expectation());
        }
        result
    }
}

impl std::fmt::Debug for VerifiedPending {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("VerifiedPending").field("expected", &self.expected).finish_non_exhaustive()
    }
}

/// Cancellation after taking the capability leaves the original opening for recovery.
struct RollGuard<'a>(Option<(&'a Stand, &'a [RetainedClaim])>);

impl Drop for RollGuard<'_> {
    fn drop(&mut self) {
        if let Some((stand, snapshot)) = self.0 {
            let mut retained = lock(&stand.retained_claims);
            stand.mark_unknown();
            for entry in snapshot {
                entry.retain(&mut retained);
            }
        }
    }
}

/// What a failed append says of its rows. An equivocation names a batch under this writer's key that the seat did not
/// send, so the seat no longer knows what its segment holds.
fn reply_of(error: &WriteError) -> Reply {
    if turn::leaves_nothing(answer_of(error)) { Reply::Refused } else { Reply::Lost }
}

/// The kind of a failed call.
fn answer_of(error: &WriteError) -> Answer {
    match error {
        WriteError::Definite(Refusal::Fenced | Refusal::HeadMoved { .. }) => Answer::Fenced,
        WriteError::Definite(Refusal::Equivocated { .. }) => Answer::Equivocated,
        WriteError::Definite(Refusal::Unreachable | Refusal::Busy) => Answer::Unavailable,
        WriteError::Definite(Refusal::Corrupted) => Answer::Corrupted,
        WriteError::Definite(_) => Answer::Refused,
        WriteError::Unknown(Unknown { cause: UnknownCause::Equivocated { .. } }) => Answer::EquivocatedInDoubt,
        WriteError::Unknown(_) => Answer::Unknown,
    }
}

/// One append its seat counts as owed. Dropped without a judgement it is lost.
struct Sending(Option<Arc<Mutex<OwedRows>>>);

impl Sending {
    fn begin(owed: &Arc<Mutex<OwedRows>>) -> Self {
        lock(owed).send();
        Self(Some(Arc::clone(owed)))
    }

    /// Judges the append once. A later judgement of it changes nothing.
    fn judge(&mut self, reply: Reply) {
        if let Some(owed) = self.0.take() {
            lock(&owed).reply(reply);
        }
    }
}

impl Drop for Sending {
    fn drop(&mut self) { self.judge(Reply::Lost); }
}

struct InFlightGuard {
    claim: AppendExpectation,
    stand: Arc<Stand>,
    sending: Sending,
    held: Option<OwnedRwLockReadGuard<Option<Box<dyn Writer>>>>,
    settled: bool,
}

impl InFlightGuard {
    fn new(
        stand: Arc<Stand>, held: OwnedRwLockReadGuard<Option<Box<dyn Writer>>>, sending: Sending, claim: AppendExpectation,
    ) -> Self {
        Self { stand, held: Some(held), sending, claim, settled: false }
    }

    /// An append with no judgement yet is lost. It is counted so before a roll or a resumption can take the capability.
    fn release_hold(&mut self) {
        self.sending.judge(Reply::Lost);
        self.held.take();
    }

    fn settle(&mut self) {
        self.settled = true;
    }
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        if !self.settled {
            self.stand.mark_unknown_claim(self.claim);
        }
        self.release_hold();
    }
}

/// The evidence that `log`'s database, which was born to continue `lost`, may take its first seat. It is asked once, before the
/// head becomes `Hot` (Pass B §3.1, TB-11(ii), §5 invariant 5). [`link`] decides over the checked head of `lost`.
async fn verify_loss_link(log: &DatabaseLog, lost: DatabaseId, child_basis: &RootBasis) -> rtdb_value::error::Result<Linked> {
    let predecessor = log.sibling(lost.uuid());
    let head = match predecessor.head().await {
        Ok(versioned) => versioned,
        Err(Refusal::NotFound) => return Err(loss_undeclared(log.database())),
        Err(error) => return Err(crate::log_error(error)),
    };
    predecessor.check_head(&head.value).map_err(crate::log_error)?;
    let (declared, birth) = declared_loss(&predecessor, &head, log, child_basis).await?;
    let linked = link(log.db.db.0, lost.uuid().as_u128(), declared, birth).ok_or_else(|| loss_undeclared(log.database()))?;
    crate::head_annex::HeadAnnex::decode(&head.annex).ok_or_else(|| crate::log_error(Refusal::Corrupted))?;
    predecessor.require_end_envelope(&head).await.map_err(crate::log_error)?;
    Ok(linked)
}

/// What `head`, the checked head of `predecessor`, declares, and the birth of `child` on `child_basis` beside it.
async fn declared_loss(
    predecessor: &DatabaseLog, head: &Versioned<Head>, child: &DatabaseLog, child_basis: &RootBasis,
) -> rtdb_value::error::Result<(Declared, Birth)> {
    let Head::End { basis: RootBasis::Lost { durable, .. }, cause: EndCause::Lost { successor }, .. } = &head.value else {
        return Ok((Declared::Nothing, Birth::Other));
    };
    let (cut, birth) = loss_sides(durable, child_basis);
    let above_images = head.value.unrooted_segment().is_some();
    // The control record names the birth basis that the loss was judged with.
    let recorded = if above_images {
        let survivor = predecessor.loss_survivor(head).await.map_err(crate::log_error)?;
        Some((survivor.map(crate::lost_end::Survivor::point), crate::lost_end::Survivor::of(child_basis).map(crate::lost_end::Survivor::point)))
    } else {
        None
    };
    let cut = cut_told(above_images, cut, recorded).ok_or_else(|| crate::log_error(Refusal::Corrupted))?;
    let successor = successor.as_ref().map(|(pool, named)| Named { database: named.0, same_domain: pool.domain == child.db.pool.domain });
    Ok((Declared::Loss { database: predecessor.db.db.0, successor, cut }, birth))
}

/// Whether a loss successor of `lost` born on `child_basis` continues exactly `durable`, the point the loss declares. The
/// successor's first seat requires it of the sealed End, and a declared loss requires it before it seals one.
pub fn matches_loss_basis(lost: DatabaseId, durable: &DurablePoint, child_basis: &RootBasis) -> bool {
    let (cut, birth) = loss_sides(durable, child_basis);
    continues(lost.uuid().as_u128(), &cut, &birth)
}

/// The point that a loss declares and the birth of its successor, each as [`continues`] compares them.
fn loss_sides(durable: &DurablePoint, child_basis: &RootBasis) -> (Cut, Birth) {
    let (cut, ended_on) = match durable {
        DurablePoint::Empty => (Cut::Empty, None),
        DurablePoint::Checkpoint(checkpoint) => (Cut::Checkpoint { database: checkpoint.db.db.0, through: checkpoint.through.0 }, Some(checkpoint)),
        DurablePoint::Fork { parent, cap } => (Cut::Fork { cap: cap.0 }, Some(parent)),
    };
    let birth = match child_basis {
        RootBasis::Empty => Birth::Empty,
        RootBasis::Fork { parent, cap } => Birth::Fork { same_parent: ended_on == Some(parent), cap: cap.0 },
        RootBasis::Checkpoint(_) | RootBasis::Lost { .. } => Birth::Other,
    };
    (cut, birth)
}

enum RecoveryEvidence<'a> {
    Live(Lsn),
    Rolled(logkeeper_contract::InstalledCut<'a>),
}

fn classify_claim_found(settled: ReadResult<AppendSettlement>) -> ReadResult<Found> {
    Ok(match settled {
        Ok(AppendSettlement::Admitted(_)) => Found::Admitted,
        Ok(AppendSettlement::Excluded { .. }) => Found::Excluded,
        Ok(AppendSettlement::Lost(lost)) => Found::Lost { covered: lost.covered },
        Err(Refusal::Corrupted) => Found::Contradicted,
        Ok(AppendSettlement::Undecided) => Found::Unread,
        Err(refusal) => return Err(refusal),
    })
}

async fn settle_one_claim(
    log: &DatabaseLog, stand: &Stand, entry: RetainedClaim, evidence: &RecoveryEvidence<'_>,
) -> ReadResult<Settled> {
    let claim = entry.expectation();
    let settled = match evidence {
        RecoveryEvidence::Live(_) => claim.settle(
            log.head_reads().as_ref(), log.segments().as_ref(), &stand.segment, log.verifier.as_ref(),
        ).await,
        RecoveryEvidence::Rolled(cut) => cut.settle(&claim, log.segments().as_ref()).await,
    };
    Ok(Settled {
        acknowledged: matches!(entry, RetainedClaim::Verified(_)),
        last: claim.last().0,
        found: classify_claim_found(settled)?,
    })
}

/// Reads the settlement of each claim until one disagrees with the end, and acts on what [`settle_claims`] says of it. An
/// inaccessible packet leaves custody on the unknown opening. A contradiction withdraws the capability. Loss never confers
/// authority to continue writing.
async fn settlement_agrees(
    log: &DatabaseLog, stand: &Stand, claims: &[RetainedClaim], evidence: RecoveryEvidence<'_>,
) -> Result<bool, RecoveryError> {
    let seen = match &evidence {
        RecoveryEvidence::Live(end) => Seen::Live { through: end.0 },
        RecoveryEvidence::Rolled(_) => Seen::Rolled,
    };
    let agreed = drive(settle_claims::begin(claims, seen), |entry| settle_one_claim(log, stand, entry, &evidence))
        .await.map_err(RecoveryError::Settlement)?;
    match agreed {
        Ok(()) => Ok(true),
        Err(Disagrees::Contradicts) => Ok(false),
        Err(Disagrees::Fenced) => { stand.mark_fenced(); Err(Refusal::Fenced.into()) }
        Err(Disagrees::Unsettled) => Err(WriteError::unknown(UnknownCause::Append).into()),
    }
}

/// `outcome` of a call on the capability `stand` names, marking its segment when the call was answered `Fenced` or
/// `Equivocated`, or separately when an append needs its end recovered. A pending append observes the stand it sent on.
fn observed<T>(stand: &Stand, outcome: WriteResult<T>) -> WriteResult<T> {
    match turn::mark(outcome.as_ref().map_or_else(answer_of, |_| Answer::Done)) {
        Mark::Nothing => {}
        Mark::Fenced => stand.mark_fenced(),
        Mark::Doubtful => stand.mark_unknown(),
    }
    outcome
}

/// The refusal a read-only call's outcome carries; such a call is never `Unknown`.
fn definite(error: WriteError) -> Refusal {
    match error {
        WriteError::Definite(refusal) => refusal,
        WriteError::Unknown(_) => Refusal::Unreachable,
    }
}

fn lock<T>(value: &Mutex<T>) -> MutexGuard<'_, T> {
    value.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(any(test, feature = "test-fixtures"))]
#[allow(clippy::unwrap_used, reason = "Only tests link it.")]
pub mod test_support {
    use std::collections::VecDeque;
    use std::sync::{Arc, Mutex};

    use logkeeper_contract::{
        AppendExpectation, Appended, BatchSeal, BoxFuture, Checkpoint, Digest32, Head, LeaseStart, LiveSettlement, Lsn, Pending,
        ReadResult, Record, ResealFailed, SegmentRef, Stamps, TenureSigner, Versioned, WriteResult, Writer,
    };

    use super::lock;

    /// Scripted acknowledgement rewrite applied by [`InterceptAck`] across the [`Writer`] boundary.
    pub enum AckRewrite {
        Pass,
        TruncateQuorum,
        EmptyReply,
        MismatchExpectation,
        ReplaceWith(Appended),
        Hold(tokio::sync::oneshot::Receiver<()>),
    }

    /// Test wrapper over a [`Writer`] capability that captures or rewrites raw `Appended` replies.
    pub struct InterceptAck {
        inner: Box<dyn Writer>,
        script: Arc<Mutex<VecDeque<AckRewrite>>>,
        captured: Arc<Mutex<Vec<Appended>>>,
    }

    impl InterceptAck {
        pub fn new(
            inner: Box<dyn Writer>,
            script: Arc<Mutex<VecDeque<AckRewrite>>>,
        ) -> (Self, Arc<Mutex<Vec<Appended>>>) {
            let captured = Arc::new(Mutex::new(Vec::new()));
            (Self { inner, script, captured: Arc::clone(&captured) }, captured)
        }
    }

    fn capture_pending(
        pending: Pending,
        captured: Arc<Mutex<Vec<Appended>>>,
        release: Option<tokio::sync::oneshot::Receiver<()>>,
    ) -> Pending {
        pending.map_outcome(move |outcome| Box::pin(async move {
            let result = outcome.await;
            if let Ok(appended) = &result { lock(&captured).push(appended.clone()); }
            if let Some(release) = release { let _ = release.await; }
            result
        }))
    }

    fn replace_pending(pending: Pending, replacement: Appended) -> Pending {
        pending.map_outcome(move |outcome| Box::pin(async move {
            outcome.await.map(|_| replacement)
        }))
    }

    fn mismatch_pending(pending: Pending) -> Pending {
        let wrong = AppendExpectation::for_plain_root(
            pending.segment(), pending.at(), pending.last(), [0xEE; 32], pending.expectation().max_wall_us(),
        ).unwrap();
        Pending::new(wrong, LeaseStart::none(), Box::pin(async move { pending.await }))
    }

    fn truncate_pending(pending: Pending) -> Pending {
        pending.map_outcome(|outcome| Box::pin(async move {
            let mut appended = outcome.await?;
            if let Appended::Committed { stamps, .. } = &mut appended { stamps.stamps.truncate(1); }
            Ok(appended)
        }))
    }

    fn rewrite_pending(
        action: AckRewrite,
        segment: logkeeper_contract::SegmentId,
        pending: Pending,
        captured: Arc<Mutex<Vec<Appended>>>,
    ) -> Pending {
        match action {
            AckRewrite::Pass => capture_pending(pending, captured, None),
            AckRewrite::Hold(release) => capture_pending(pending, captured, Some(release)),
            AckRewrite::TruncateQuorum => truncate_pending(pending),
            AckRewrite::EmptyReply => {
                let end = pending.last();
                replace_pending(pending, Appended::Empty { segment, end, chain: [0; 32] })
            }
            AckRewrite::MismatchExpectation => mismatch_pending(pending),
            AckRewrite::ReplaceWith(replacement) => replace_pending(pending, replacement),
        }
    }

    impl Writer for InterceptAck {
        fn segment(&self) -> &SegmentRef { self.inner.segment() }
        fn installed_head(&self) -> &Versioned<Head> { self.inner.installed_head() }
        fn stamps(&self) -> BoxFuture<'_, ReadResult<Stamps>> { self.inner.stamps() }
        fn settle_live(&self) -> BoxFuture<'_, WriteResult<LiveSettlement>> { self.inner.settle_live() }
        fn tenure_signer(&self) -> ReadResult<TenureSigner> { self.inner.tenure_signer() }
        fn append_with_ceiling(&self, at: Lsn, records: Vec<Record>, max_wall_us: Option<i64>, start: LeaseStart) -> WriteResult<Pending> {
            let action = lock(&self.script).pop_front().unwrap_or(AckRewrite::Pass);
            let pending = self.inner.append_with_ceiling(at, records, max_wall_us, start)?;
            Ok(rewrite_pending(action, self.inner.segment().id, pending, Arc::clone(&self.captured)))
        }
        fn ready(&self) -> BoxFuture<'_, ()> { self.inner.ready() }
        fn checkpoint(&self, through: Lsn, root: Digest32, last_masking: Lsn) -> ReadResult<Checkpoint> {
            self.inner.checkpoint(through, root, last_masking)
        }
        fn committed_seal(&self, through: Lsn) -> ReadResult<BatchSeal> { self.inner.committed_seal(through) }
        fn committed_seal_holding(&self, at: Lsn) -> ReadResult<BatchSeal> { self.inner.committed_seal_holding(at) }
        fn crowded(&self) -> bool { self.inner.crowded() }
        fn needs_reseal(&self) -> bool { self.inner.needs_reseal() }
        fn reseal(self: Box<Self>, checkpoint: Option<Checkpoint>) -> BoxFuture<'static, Result<Box<dyn Writer>, ResealFailed>> {
            let script = Arc::clone(&self.script);
            let captured = Arc::clone(&self.captured);
            Box::pin(async move {
                match self.inner.reseal(checkpoint).await {
                    Ok(fresh) => Ok(Box::new(InterceptAck { inner: fresh, script, captured }) as Box<dyn Writer>),
                    Err(mut failed) => {
                        failed.writer = failed.writer.map(|writer| Box::new(InterceptAck {
                            inner: writer, script, captured,
                        }) as Box<dyn Writer>);
                        Err(failed)
                    }
                }
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;
    use std::sync::Arc;

    use logkeeper_contract::{
        AppendVerificationError, BoxFuture, CellId, DbId, Head, Heads, Maintenance, Next, NoRoots, NodeId,
        Pending, ResealFailed, Sealed,
    };
    use logkeeper_testkit::{MemoryLog, MemoryLogWorld};

    use super::*;

    const TAKEOVER_QUIET: Duration = Duration::from_secs(1);
    /// The keepers' quiet window the head-lease tests judge with.
    const Q: Duration = Duration::from_millis(100);
    /// The lease clock's rate bound the head-lease tests judge with.
    const RATE: u32 = logkeeper_contract::DEFAULT_MAX_RATE_PPM;

    #[tokio::test]
    async fn installed_cut_decides_the_packet_but_only_uncertain_claims_can_be_excluded() {
        let (world, handle, capability) = hot_writer().await;
        let log = database_log(&world, handle, capability.segment().db());
        let seat = Seat::new(capability, Vec::new(), std::time::Instant::now);
        let stand = seat.stand();
        let first = stand.segment.genesis.base;
        let reply = seat.append(first, record(), AppendKind::Other, identities(&world)).await.unwrap();
        let packet = RetainedClaim::Verified(reply.packet().expectation());
        let beyond = AppendExpectation::for_records(stand.segment.id, Lsn(first.0 + 1), &record(), None).unwrap();
        let mut two = record();
        two.extend(record());
        let split = AppendExpectation::for_records(stand.segment.id, first, &two, None).unwrap();
        assert_eq!(settlement_agrees(&log, &stand, &[packet], RecoveryEvidence::Live(Lsn(first.0 - 1))).await, Ok(false));
        assert_eq!(settlement_agrees(&log, &stand, &[RetainedClaim::Uncertain(beyond)], RecoveryEvidence::Live(first)).await,
            Err(WriteError::unknown(UnknownCause::Append).into()));
        let writer = seat.held.write().await.take().unwrap();
        let Ok(fresh) = writer.reseal(None).await else { panic!("failed to install successor") };
        let rolled = || RecoveryEvidence::Rolled(logkeeper_contract::InstalledCut::from_writer(
            &stand.segment, &[], fresh.as_ref(), log.verifier.as_ref(),
        ).unwrap());
        assert_eq!(settlement_agrees(&log, &stand, &[packet, RetainedClaim::Uncertain(beyond)], rolled()).await, Ok(true));
        assert_eq!(settlement_agrees(&log, &stand, &[packet, RetainedClaim::Verified(beyond)], rolled()).await, Ok(false));
        assert_eq!(settlement_agrees(&log, &stand, &[RetainedClaim::Uncertain(split)], rolled()).await, Ok(false));
        assert_eq!(settlement_agrees(&log, &stand, &[RetainedClaim::Uncertain(beyond)], RecoveryEvidence::Live(first)).await, Ok(false));
    }

    fn identities(world: &Arc<std::sync::Mutex<MemoryLogWorld>>) -> Arc<dyn EvidenceVerifier> {
        world.lock().unwrap().identities()
    }

    async fn hot_writer() -> (Arc<std::sync::Mutex<MemoryLogWorld>>, MemoryLog, Box<dyn Writer>) {
        let world = MemoryLog::world(Duration::from_millis(100));
        let (cell, pool) = (CellId::new("cell").unwrap(), logkeeper_testkit::test_pool("pool"));
        let log = MemoryLog::handle(&world, [1; 32], NodeId(1), cell.clone(), pool.clone(), Arc::new(NoRoots));
        let db = logkeeper_contract::DbRef { cell, pool, db: DbId(7) };
        let born = log.birth(&db, logkeeper_contract::Birth::empty(db.db, bytes::Bytes::from_static(b"root"))).await.unwrap();
        match log.seal(logkeeper_contract::SealEnvelope::new(&db, born.version, logkeeper_contract::Next::Hot { checkpoint: None, last_allowed: None })).await.unwrap() {
            Sealed::Hot { writer, .. } => (world, log, writer),
            Sealed::Settled(head) => panic!("a wake returns the writer, not {head:?}"),
        }
    }

    mod witness_rounds {
        use std::sync::atomic::AtomicI64;

        use futures::{FutureExt, poll};
        use logkeeper_contract::{Member, AcceptedPage, PlainBatch, Query, QuorumFenceOutcome, Scope, Stamps};
        use tokio::sync::Semaphore;

        use super::*;
        use crate::{KeeperTime, segment_log::SeatedLog};

        struct ControlledStamps {
            inner: Arc<dyn SegmentReads>,
            world: Arc<Mutex<MemoryLogWorld>>,
            base: i64,
            rounds: AtomicI64,
            release: Semaphore,
            fail: i64,
        }

        impl SegmentReads for ControlledStamps {
            fn query<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, ReadResult<Query>> {
                self.inner.query(segment)
            }
            fn read<'a>(&'a self, segment: &'a SegmentRef, from: Lsn, max: usize) -> BoxFuture<'a, ReadResult<AcceptedPage>> {
                self.inner.read(segment, from, max)
            }
            fn read_sealed<'a>(&'a self, segment: &'a SegmentRef, sealed: &'a logkeeper_contract::NamedCheckpoint, from: Lsn, max: usize) -> BoxFuture<'a, ReadResult<AcceptedPage>> {
                self.inner.read_sealed(segment, sealed, from, max)
            }
            fn predecessor<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, ReadResult<Option<SegmentRef>>> {
                self.inner.predecessor(segment)
            }
            fn genesis<'a>(&'a self, db: &'a logkeeper_contract::DbRef, segment: SegmentId, members: &'a [Member]) -> BoxFuture<'a, ReadResult<SegmentRef>> {
                self.inner.genesis(db, segment, members)
            }
            fn latest_seal<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, ReadResult<Option<BatchSeal>>> {
                self.inner.latest_seal(segment)
            }
            fn seals_after<'a>(&'a self, segment: &'a SegmentRef, after: Lsn, through: Lsn, max: usize) -> BoxFuture<'a, ReadResult<Vec<BatchSeal>>> {
                self.inner.seals_after(segment, after, through, max)
            }
            fn seal_holding<'a>(&'a self, segment: &'a SegmentRef, at: Lsn) -> BoxFuture<'a, ReadResult<BatchSeal>> {
                self.inner.seal_holding(segment, at)
            }
            fn plain_batch<'a>(&'a self, segment: &'a SegmentRef, at: Lsn) -> BoxFuture<'a, ReadResult<PlainBatch>> {
                self.inner.plain_batch(segment, at)
            }
            fn plain_batch_sealed<'a>(&'a self, segment: &'a SegmentRef, sealed: &'a logkeeper_contract::NamedCheckpoint, at: Lsn) -> BoxFuture<'a, ReadResult<PlainBatch>> {
                self.inner.plain_batch_sealed(segment, sealed, at)
            }
            fn recovery_bound<'a>(&'a self, segment: &'a SegmentRef, held: &'a BatchSeal) -> BoxFuture<'a, ReadResult<BatchSeal>> {
                self.inner.recovery_bound(segment, held)
            }
            fn stamp<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, ReadResult<Stamps>> {
                Box::pin(async move {
                    let round = self.rounds.fetch_add(1, Ordering::SeqCst) + 1;
                    self.world.lock().unwrap().set_time(self.base + round);
                    let stamps = self.inner.stamp(segment).await?;
                    self.release.acquire().await.unwrap().forget();
                    if round == self.fail {
                        return Err(Refusal::Unreachable);
                    }
                    Ok(stamps)
                })
            }
            fn open_votes<'a>(
                &'a self, segment: &'a SegmentRef, max_links: usize,
            ) -> BoxFuture<'a, ReadResult<Option<(Lsn, logkeeper_contract::HeldVotes)>>> {
                self.inner.open_votes(segment, max_links)
            }
            fn quorum_fence<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, ReadResult<QuorumFenceOutcome>> {
                self.inner.quorum_fence(segment)
            }
        }

        async fn fixture(fail: i64) -> (SeatedLog, Arc<ControlledStamps>) {
            let (world, handle, capability) = hot_writer().await;
            let db = capability.segment().db();
            let scope = Scope { cell: db.cell.clone(), pool: db.pool.clone() };
            let mut log = {
                let state = world.lock().unwrap();
                crate::PoolLog::over(rtdb_effects::system::monotonic(), Arc::new(handle), state.segment_keys(), state.identities(), crate::CellLimits::TEST_DEFAULT, scope)
                    .database(uuid::Uuid::from_u128(db.db.0))
            };
            let stamps = Arc::new(ControlledStamps {
                inner: log.segments().clone(), world, base: 1_800_000_000_000_000,
                rounds: AtomicI64::new(0), release: Semaphore::new(0), fail,
            });
            log.set_fixture_segments(stamps.clone());
            let writer = Arc::new(Seat::new(capability, Vec::new(), std::time::Instant::now));
            (SeatedLog { log, writer, epoch: rtdb_value::coord::WriterEpoch(1), witnessed: Arc::default() }, stamps)
        }

        #[tokio::test]
        async fn append_ceiling_refuses_before_storage_and_allows_the_same_position() {
            use crate::segment_log::{AppendFailure, Claim, SealedRows, SegmentLog, SegmentLogError};

            let (seat, clock) = fixture(0).await;
            let at = seat.segment().genesis.base;
            let wall = 1;
            clock.world.lock().unwrap().set_time(wall);
            let log = SegmentLog::aligned(uuid::Uuid::from_u128(seat.log.db.db.0), logkeeper_contract::Replication::Standard).seated(seat);
            let records = Arc::new(SealedRows::raw(vec![(at, record().pop().unwrap())]));
            let send = |ceiling| log.send_shared_with_ceiling(Arc::clone(&records), AppendKind::Submits, Some(ceiling));
            let Claim::Sent(refused) = send(wall - 1).await.unwrap() else { panic!("idle seat") };
            assert_eq!(refused.await, Err(AppendFailure::Definite(SegmentLogError::WallAhead { wall_us: wall })));
            assert_eq!(log.head().await.unwrap(), Lsn(at.0 - 1));
            let Claim::Sent(accepted) = send(wall).await.unwrap() else { panic!("released position") };
            let observed = accepted.await.unwrap();
            assert_eq!(observed.head, at);
            assert_eq!(observed.stamps.unwrap().latest(), Some(wall));
        }

        #[tokio::test]
        async fn a_writer_that_pauses_after_its_check_is_refused_by_the_keepers() {
            use crate::segment_log::{AppendFailure, Claim, SealedRows, SegmentLog, SegmentLogError};

            /// Admits every check. Only its instant is left to stop a late send.
            struct Until(AtomicI64);

            impl crate::database_scope::CellWriteFence for Until {
                fn check(&self, _: &logkeeper_contract::CellId) -> BoxFuture<'_, ReadResult<()>> {
                    Box::pin(async { Ok(()) })
                }

                fn append_ceiling(&self) -> Option<i64> { Some(self.0.load(Ordering::SeqCst)) }
            }

            let (mut seat, clock) = fixture(0).await;
            let at = seat.segment().genesis.base;
            let late = 21;
            clock.world.lock().unwrap().set_time(late);
            let until = Arc::new(Until(AtomicI64::new(late - 1)));
            let db = seat.log.db.db.0;
            seat.log = seat.log.pool().with_cell_write_fence(until.clone()).database(uuid::Uuid::from_u128(db));
            assert_eq!(seat.log.bounded_append(Some(late + 5)), Some(late - 1));
            assert_eq!(seat.log.bounded_append(Some(late - 5)), Some(late - 5));
            let log = SegmentLog::aligned(uuid::Uuid::from_u128(db), logkeeper_contract::Replication::Standard).seated(seat);
            let records = Arc::new(SealedRows::raw(vec![(at, record().pop().unwrap())]));

            let Claim::Sent(refused) = log.send_shared(Arc::clone(&records), AppendKind::Submits).await.unwrap() else { panic!("idle seat") };
            assert_eq!(refused.await, Err(AppendFailure::Definite(SegmentLogError::WallAhead { wall_us: late })));
            assert_eq!(log.head().await.unwrap(), Lsn(at.0 - 1));

            until.0.store(late, Ordering::SeqCst);
            let Claim::Sent(accepted) = log.send_shared(records, AppendKind::Submits).await.unwrap() else { panic!("released position") };
            assert_eq!(accepted.await.unwrap().head, at);
        }

        #[tokio::test]
        async fn idle_caller_starts_one_round_on_first_poll() {
            let (seat, stamps) = fixture(0).await;
            stamps.release.add_permits(1);
            let sample = seat.prepare_witness().now_or_never().unwrap().unwrap();
            assert_eq!(stamps.rounds.load(Ordering::SeqCst), 1);
            assert_eq!(KeeperTime::seated(&seat).consume(sample).unwrap().lower().0, stamps.base + 1);
        }

        #[tokio::test]
        async fn a_closed_refresh_group_draws_only_its_declared_subscriptions() {
            let (seat, stamps) = fixture(0).await;
            let clock = KeeperTime::seated(&seat);
            stamps.release.add_permits(1);
            let mut group = seat.prepare_cohort(NonZeroUsize::new(2).unwrap()).await.unwrap();
            for _ in 0..2 {
                assert_eq!(clock.consume(group.next().unwrap()).unwrap().lower().0, stamps.base + 1);
            }
            assert!(group.next().is_none());
            assert_eq!(stamps.rounds.load(Ordering::SeqCst), 1);
        }

        #[tokio::test]
        async fn arrivals_during_a_challenge_share_only_the_next_round() {
            let (seat, stamps) = fixture(0).await;
            let clock = KeeperTime::seated(&seat);
            let mut first = Box::pin(seat.prepare_witness());
            assert!(poll!(&mut first).is_pending());
            let mut callers = Vec::new();
            for _ in 0..8 {
                let mut caller = Box::pin(seat.prepare_witness());
                assert!(poll!(&mut caller).is_pending());
                callers.push(caller);
            }
            assert_eq!(stamps.rounds.load(Ordering::SeqCst), 1);
            stamps.release.add_permits(1);
            assert_eq!(clock.consume(first.await.unwrap()).unwrap().upper().0, stamps.base + 1);
            assert!(poll!(&mut callers[0]).is_pending());
            assert_eq!(stamps.rounds.load(Ordering::SeqCst), 2);
            let mut late = Box::pin(seat.prepare_witness());
            assert!(poll!(&mut late).is_pending());
            stamps.release.add_permits(1);
            for caller in callers {
                let sample = caller.now_or_never().unwrap().unwrap();
                assert_eq!(clock.consume(sample).unwrap().lower().0, stamps.base + 2);
            }
            assert_eq!(stamps.rounds.load(Ordering::SeqCst), 2);
            stamps.release.add_permits(1);
            assert_eq!(clock.consume(late.await.unwrap()).unwrap().lower().0, stamps.base + 3);
        }

        #[tokio::test(start_paused = true)]
        async fn dropping_the_first_leader_wakes_the_waiting_room() {
            let (seat, stamps) = fixture(0).await;
            let mut first = Box::pin(seat.prepare_witness());
            assert!(poll!(&mut first).is_pending());
            let queued = futures::future::join(seat.prepare_witness(), seat.prepare_witness());
            let cancel = async {
                drop(first);
                stamps.release.add_permits(1);
            };
            let finish = futures::future::join(queued, cancel);
            let ((a, b), ()) = tokio::time::timeout(Duration::from_secs(1), finish).await.unwrap();
            let clock = KeeperTime::seated(&seat);
            assert_eq!(clock.consume(a.unwrap()).unwrap().lower().0, stamps.base + 2);
            assert_eq!(clock.consume(b.unwrap()).unwrap().lower().0, stamps.base + 2);
            assert_eq!(stamps.rounds.load(Ordering::SeqCst), 2);
        }

        #[tokio::test(start_paused = true)]
        async fn cancelled_leaders_release_the_gate_and_the_closed_room() {
            let (seat, stamps) = fixture(0).await;
            let mut first = Box::pin(seat.prepare_witness());
            let mut second = Box::pin(seat.prepare_witness());
            let mut follower = Box::pin(seat.prepare_witness());
            assert!(poll!(&mut first).is_pending());
            assert!(poll!(&mut second).is_pending());
            assert!(poll!(&mut follower).is_pending());
            drop(first);
            assert!(poll!(&mut second).is_pending());
            assert_eq!(stamps.rounds.load(Ordering::SeqCst), 2);
            let mut next = Box::pin(seat.prepare_witness());
            assert!(poll!(&mut next).is_pending());
            drop(second);
            stamps.release.add_permits(2);
            let both = async { futures::join!(follower, next) };
            let (a, b) = tokio::time::timeout(Duration::from_secs(1), both).await.unwrap();
            assert!(a.is_ok() && b.is_ok());
            assert_eq!(stamps.rounds.load(Ordering::SeqCst), 4);
        }

        #[tokio::test]
        async fn a_failed_round_reaches_its_members_and_leaves_the_stand_ready() {
            let (seat, stamps) = fixture(2).await;
            let mut first = Box::pin(seat.prepare_witness());
            let mut second = Box::pin(seat.prepare_witness());
            let mut follower = Box::pin(seat.prepare_witness());
            assert!(poll!(&mut first).is_pending());
            assert!(poll!(&mut second).is_pending());
            assert!(poll!(&mut follower).is_pending());
            stamps.release.add_permits(3);
            first.await.unwrap();
            for caller in [second, follower] {
                assert_eq!(caller.now_or_never().unwrap().err().unwrap().code, crate::errors::UNWITNESSED);
            }
            seat.prepare_witness().now_or_never().unwrap().unwrap();
            assert_eq!(stamps.rounds.load(Ordering::SeqCst), 3);
        }

        #[tokio::test]
        async fn a_republished_stand_starts_independently_and_withdrawal_invalidates_its_witness() {
            let (seat, stamps) = fixture(0).await;
            let clock = KeeperTime::seated(&seat);
            let old = seat.segment().id;
            seat.writer.roll(old, None).await.unwrap();
            let retained = seat.stand();
            let mut first = Box::pin(seat.prepare_witness());
            assert!(poll!(&mut first).is_pending());
            seat.writer.forget(&[old]);
            let mut fresh = Box::pin(seat.prepare_witness());
            assert!(poll!(&mut fresh).is_pending());
            assert_eq!(stamps.rounds.load(Ordering::SeqCst), 2);
            stamps.release.add_permits(3);
            assert!(clock.consume(first.await.unwrap()).is_none());
            assert!(!retained.fence_seen());
            assert!(clock.consume(fresh.await.unwrap()).is_some());
            let sample = seat.prepare_witness().await.unwrap();
            drop(seat.writer.withdraw().await);
            assert!(clock.consume(sample).is_none());
        }
    }

    /// The head register a [`Log`] writes through, counting every write that reaches RTDB's judge above it.
    struct CountedJudge {
        judge: Arc<crate::scoped_head::ScopedHeadRegisters>,
        puts: std::sync::atomic::AtomicUsize,
    }

    impl CountedJudge {
        fn puts(&self) -> usize { self.puts.load(std::sync::atomic::Ordering::SeqCst) }
    }

    impl logkeeper::HeadRegister for CountedJudge {
        fn reserve_genesis<'a>(
            &'a self, genesis: &'a logkeeper_contract::SegmentGenesis, tag: &'a logkeeper::Tag, seal: &'a logkeeper_contract::SealEnvelope,
        ) -> logkeeper_contract::BoxFuture<'a, Result<(), logkeeper::RegisterError>> {
            logkeeper::HeadRegister::reserve_genesis(self.judge.as_ref(), genesis, tag, seal)
        }

        fn excluded_genesis<'a>(
            &'a self, db: &'a logkeeper_contract::DbRef, id: logkeeper_contract::SegmentId, expected: logkeeper_contract::HeadVersion,
        ) -> logkeeper_contract::BoxFuture<'a, Result<bool, logkeeper::RegisterError>> {
            logkeeper::HeadRegister::excluded_genesis(self.judge.as_ref(), db, id, expected)
        }

        fn abandoned_genesis<'a>(
            &'a self, db: &'a logkeeper_contract::DbRef, id: logkeeper_contract::SegmentId, expected: logkeeper_contract::HeadVersion,
        ) -> logkeeper_contract::BoxFuture<'a, Result<bool, logkeeper::RegisterError>> {
            logkeeper::HeadRegister::abandoned_genesis(self.judge.as_ref(), db, id, expected)
        }

        fn get<'a>(&'a self, key: &'a str) -> logkeeper_contract::BoxFuture<'a, Result<Option<(bytes::Bytes, logkeeper::Tag)>, logkeeper::RegisterError>> {
            logkeeper::HeadRegister::get(self.judge.as_ref(), key)
        }

        fn get_public<'a>(&'a self, key: &'a str) -> logkeeper_contract::BoxFuture<'a, Result<Option<(bytes::Bytes, logkeeper::Tag)>, logkeeper::RegisterError>> {
            logkeeper::HeadRegister::get_public(self.judge.as_ref(), key)
        }

        fn withdraw_genesis<'a>(
            &'a self, genesis: &'a logkeeper_contract::SegmentGenesis, envelope: &'a logkeeper_contract::SealEnvelope,
        ) -> logkeeper_contract::BoxFuture<'a, Result<(), logkeeper::RegisterError>> {
            logkeeper::HeadRegister::withdraw_genesis(self.judge.as_ref(), genesis, envelope)
        }

        fn put_if<'a>(
            &'a self, key: &'a str, bytes: bytes::Bytes, condition: logkeeper::Condition,
        ) -> logkeeper_contract::BoxFuture<'a, Result<logkeeper::Tag, logkeeper::RegisterError>> {
            self.puts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            logkeeper::HeadRegister::put_if(self.judge.as_ref(), key, bytes, condition)
        }

        fn get_directory<'a>(
            &'a self, domain: &'a logkeeper_contract::DomainId,
        ) -> logkeeper_contract::BoxFuture<'a, Result<Option<(bytes::Bytes, logkeeper::Tag)>, logkeeper::RegisterError>> {
            logkeeper::HeadRegister::get_directory(self.judge.as_ref(), domain)
        }

        fn put_directory<'a>(
            &'a self, domain: &'a logkeeper_contract::DomainId, bytes: bytes::Bytes, condition: logkeeper::Condition,
        ) -> logkeeper_contract::BoxFuture<'a, Result<logkeeper::Tag, logkeeper::RegisterError>> {
            self.puts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            logkeeper::HeadRegister::put_directory(self.judge.as_ref(), domain, bytes, condition)
        }

        fn get_with_register_input<'a>(
            &'a self, key: &'a str, db: &'a logkeeper_contract::DbRef, input: &'a bytes::Bytes,
        ) -> logkeeper_contract::BoxFuture<'a, Result<Option<(bytes::Bytes, logkeeper::Tag)>, logkeeper::RegisterError>> {
            logkeeper::HeadRegister::get_with_register_input(self.judge.as_ref(), key, db, input)
        }

        fn get_for_seal<'a>(
            &'a self, key: &'a str, envelope: &'a logkeeper_contract::SealEnvelope,
        ) -> logkeeper_contract::BoxFuture<'a, Result<Option<(bytes::Bytes, logkeeper::Tag)>, logkeeper::RegisterError>> {
            logkeeper::HeadRegister::get_for_seal(self.judge.as_ref(), key, envelope)
        }

        fn carry_hot_annex<'a>(
            &'a self, current: &'a logkeeper_contract::HeadRecord, through: logkeeper_contract::Lsn, input: Option<&'a bytes::Bytes>,
        ) -> logkeeper_contract::BoxFuture<'a, Result<bytes::Bytes, logkeeper::RegisterError>> {
            logkeeper::HeadRegister::carry_hot_annex(self.judge.as_ref(), current, through, input)
        }

        fn put_for_seal<'a>(
            &'a self, key: &'a str, bytes: bytes::Bytes, condition: logkeeper::Condition,
            envelope: &'a logkeeper_contract::SealEnvelope,
        ) -> logkeeper_contract::BoxFuture<'a, Result<logkeeper::Tag, logkeeper::RegisterError>> {
            self.puts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            logkeeper::HeadRegister::put_for_seal(self.judge.as_ref(), key, bytes, condition, envelope)
        }
    }

    fn run_scoped_test(test: impl AsyncFnOnce(&rtdb_effects::Effects)) {
        use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};
        let runtime = DeterministicEffects::new(Seed(12), FaultPlan::empty()).unwrap();
        runtime.block_on(test(&runtime.effects()));
    }

    fn scoped_test_logs(effects: &rtdb_effects::Effects) -> impl Fn(u8) -> (DatabaseLog, Arc<CountedJudge>) {
        use logkeeper::{KeeperSet, Log, LogConfig, MemoryRegisters};
        use logkeeper_contract::Scope;
        use logkeeper_testkit::MemorySegmentKeys;

        let scope = Scope { cell: CellId::new("cell").unwrap(), pool: logkeeper_testkit::test_pool("pool") };
        let (keepers, ports) = crate::memory::in_process_simulated(
            scope.cell.clone(), 3, 3, TAKEOVER_QUIET.as_millis() as u64, logkeeper_contract::ClockBounds::DEFAULT, effects,
        ).unwrap();
        let store = Arc::new(MemoryRegisters::new());
        let keys = Arc::new(MemorySegmentKeys::new());
        move |node: u8| {
            let crate::keeper::KeeperBoundary::Standard { port, .. } =
                ports.boundary([node; 32], NodeId(node.into()), scope.pool.clone()) else {
                    unreachable!("in-process keepers use the standard boundary")
                };
            let judge = Arc::new(crate::scoped_head::ScopedHeadRegisters::new(store.clone()));
            let attempts = Arc::new(CountedJudge { judge: judge.clone(), puts: Default::default() });
            let log = Arc::new(Log::new(
                port,
                attempts.clone(), keys.clone(), KeeperSet::new(keepers.members()), scope.cell.clone(),
                scope.pool.clone(), LogConfig::new(TAKEOVER_QUIET), keepers.verifier(), Arc::new(NoRoots),
                crate::keeper::node_ports(effects),
            ).unwrap());
            judge.bind_log(&log, scope.clone(), Some(|_| Ok(None))).unwrap();
            let db = crate::PoolLog::new(log, keepers.verifier(), crate::CellLimits::TEST_DEFAULT, scope.clone())
                .with_scoped_heads(judge).database(uuid::Uuid::from_u128(51));
            (db, attempts)
        }
    }

    async fn placed_head_for_uninstalled_reader(
        effects: &rtdb_effects::Effects, receiver: u8,
    ) -> (DatabaseLog, logkeeper_contract::Versioned<Head>, Arc<CountedJudge>, Seat) {
        use bytes::Bytes;
        use logkeeper_contract::Record;
        use rtdb_history::frame_header::{FrameHeader, FrameOpening};

        let open = scoped_test_logs(effects);
        let (source, _) = open(1);
        let created = source.create(Bytes::new()).await.unwrap();
        let Sealed::Hot { head, writer } = source.seal(
            created.version, Next::Hot { checkpoint: None, last_allowed: None },
        ).await.unwrap() else { panic!("expected the original writer") };
        let mut bytes = vec![10, 0x81];
        bytes.extend(writer.segment().id.0.to_be_bytes());
        bytes.extend([7; 32]);
        bytes.push(1);
        bytes.extend(29_i64.to_be_bytes());
        let header = FrameHeader::decode(&bytes).unwrap();
        assert!(header.requires_extension());
        let opening = FrameOpening { header, record_leaf: [9; 32] };
        let commitment = opening.commitment().unwrap();
        let stored = crate::segment_log::commitment::StoredFrame { opening, ciphertext: b"record" }.encode().unwrap();
        writer.send(Lsn(1), vec![Record::plain(stored, commitment)]).unwrap().await.unwrap();
        let clock = effects.monotonic().clone();
        let seat = Seat::new(writer, Vec::new(), move || clock.now().into_std());
        drop(seat.held.write().await.take().unwrap());
        effects.monotonic().sleep(TAKEOVER_QUIET * 2).await;

        let (db, attempts) = open(receiver);
        (db, head, attempts, seat)
    }

    fn assert_frame_extension_refused(error: WriteError) {
        let WriteError::Definite(Refusal::JudgeRefused { code, detail }) = &error else {
            panic!("expected a definite judge refusal, got {error:?}");
        };
        assert_eq!(code, "FRAME_EXTENSION_UNSUPPORTED");
        assert!(!detail.is_empty());
        let anomaly = crate::write_error(error);
        assert_eq!(anomaly.code, rtdb_history::errors::FRAME_EXTENSION_UNSUPPORTED);
        assert_eq!(anomaly.retry(), rtdb_value::error::Retry::Never);
        assert_eq!(anomaly.effect(), rtdb_value::error::OutcomeEffect::NotApplied);
    }

    #[test]
    fn takeover_of_an_uninstalled_placed_frame_refuses_after_one_put() {
        run_scoped_test(async |effects| {
            let (db, head, attempts, _) = placed_head_for_uninstalled_reader(effects, 2).await;
            let error = db.seal(head.version, Next::Hot { checkpoint: None, last_allowed: None }).await.unwrap_err();
            assert_frame_extension_refused(error);
            assert_eq!(attempts.puts(), 1);
            assert_eq!(db.head().await.unwrap(), head);
        });
    }

    #[test]
    fn roll_recovery_stops_at_the_first_judge_refusal() {
        run_scoped_test(async |effects| {
            let (db, head, attempts, seat) = placed_head_for_uninstalled_reader(effects, 1).await;
            let segment = head.value.segment().unwrap();
            let from = segment.id;
            let _ = seat.observed::<()>(Err(WriteError::unknown(UnknownCause::Append)));
            let error = tokio::time::timeout(Duration::from_secs(10), seat.recover_append(&db, from, head.version.0))
                .await.expect("the roll must stop on the judge refusal").unwrap_err();
            let RecoveryError::Write(error) = error else { panic!("expected the judge refusal") };
            assert_frame_extension_refused(error);
            assert!(seat.stand().fence_seen());
            assert_eq!(attempts.puts(), 1);
            assert_eq!(db.head().await.unwrap(), head);
        });
    }

    fn record() -> Vec<Record> { vec![Record::plain(bytes::Bytes::from_static(b"x"), [0; 32])] }

    #[tokio::test]
    async fn a_cell_writer_fence_refuses_revived_sends_and_withholds_in_flight_acknowledgements() {
        struct Witness(AtomicBool);

        impl crate::database_scope::CellWriteFence for Witness {
            fn check(&self, _: &logkeeper_contract::CellId) -> logkeeper_contract::BoxFuture<'_, ReadResult<()>> {
                Box::pin(async { if self.0.load(Ordering::Acquire) { Err(Refusal::Fenced) } else { Ok(()) } })
            }
        }

        let (world, _, writer) = hot_writer().await;
        let verifier = identities(&world);
        let witness = Arc::new(Witness(AtomicBool::new(false)));
        let seat = Seat::new(writer, Vec::new(), std::time::Instant::now).with_cell_write_fence(Some(witness.clone()));
        let at = seat.segment().genesis.base;
        let pending = seat.send(at, record(), AppendKind::Other, Arc::clone(&verifier)).await.unwrap();

        witness.0.store(true, Ordering::Release);
        assert_eq!(pending.await.err(), Some(VerifiedAppendError::Write(WriteError::unknown(UnknownCause::Append))));
        assert!(seat.stand().fence_seen());
        assert_eq!(seat.send(Lsn(at.0 + 1), record(), AppendKind::Other, verifier).await.err(), Some(Refusal::Fenced.into()));
    }

    struct DelayedAck(Box<dyn Writer>, Arc<dyn bijection_effects::Monotonic>, fn(u64) -> Duration);

    impl Writer for DelayedAck {
        fn segment(&self) -> &SegmentRef { self.0.segment() }
        fn installed_head(&self) -> &Versioned<Head> { self.0.installed_head() }
        fn stamps(&self) -> logkeeper_contract::BoxFuture<'_, ReadResult<logkeeper_contract::Stamps>> { self.0.stamps() }
        fn settle_live(&self) -> BoxFuture<'_, WriteResult<LiveSettlement>> { self.0.settle_live() }
        fn append_with_ceiling(&self, at: Lsn, records: Vec<Record>, max_wall_us: Option<i64>, start: LeaseStart) -> WriteResult<Pending> {
            let pending = self.0.append_with_ceiling(at, records, max_wall_us, start)?;
            let monotonic = Arc::clone(&self.1);
            let delay = (self.2)(pending.at().0 - self.segment().genesis.base.0);
            Ok(pending.map_outcome(|outcome| Box::pin(async move {
                let result = outcome.await;
                monotonic.sleep(delay).await;
                result
            })))
        }
        fn ready(&self) -> BoxFuture<'_, ()> { self.0.ready() }
        fn checkpoint(&self, through: Lsn, root: Digest32, last_masking: Lsn) -> ReadResult<Checkpoint> {
            self.0.checkpoint(through, root, last_masking)
        }
        fn committed_seal(&self, through: Lsn) -> ReadResult<BatchSeal> { self.0.committed_seal(through) }
        fn committed_seal_holding(&self, at: Lsn) -> ReadResult<BatchSeal> { self.0.committed_seal_holding(at) }
        fn crowded(&self) -> bool { self.0.crowded() }
        fn needs_reseal(&self) -> bool { self.0.needs_reseal() }
        fn reseal(self: Box<Self>, checkpoint: Option<Checkpoint>) -> BoxFuture<'static, Result<Box<dyn Writer>, ResealFailed>> {
            self.0.reseal(checkpoint)
        }
    }

    #[test]
    fn append_capacity_samples_only_acknowledged_nonempty_sends() {
        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(0),
            rtdb_effects::deterministic::FaultPlan::empty(),
        ).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        det.block_on(async move {
            let (world, _, capability) = hot_writer().await;
            let verifier = identities(&world);
            let capacity = Arc::new(AppendCapacity::new(std::num::NonZeroUsize::new(2).unwrap(), Arc::clone(&monotonic)));
            let now = {
                let monotonic = Arc::clone(&monotonic);
                move || monotonic.now().into_std()
            };
            let writer = Seat::new(Box::new(DelayedAck(capability, monotonic, |_| Duration::from_millis(100))), Vec::new(), now)
                .with_append_capacity(Some(Arc::clone(&capacity)));
            let at = writer.segment().genesis.base;
            assert!(writer.send(Lsn(at.0 + 1), record(), AppendKind::Submits, Arc::clone(&verifier)).await.unwrap().await.is_err());
            assert_eq!(
                writer.send(at, Vec::new(), AppendKind::Other, Arc::clone(&verifier)).await.err(),
                Some(WriteError::Definite(Refusal::Malformed)),
            );
            assert_eq!(capacity.estimate(), None);

            let first = writer.send(at, [record(), record()].concat(), AppendKind::Submits, Arc::clone(&verifier)).await.unwrap();
            assert_eq!(capacity.estimate(), None);
            let second = writer.send(Lsn(at.0 + 2), record(), AppendKind::Other, Arc::clone(&verifier)).await.unwrap();
            assert!(matches!(writer.send(Lsn(at.0 + 3), record(), AppendKind::Other, Arc::clone(&verifier)).await, Err(WriteError::Definite(Refusal::Busy))));
            assert!(!writer.room().await);
            first.await.unwrap();
            let estimate = capacity.estimate().unwrap();
            assert_eq!(capacity.try_totals().unwrap().groups, 1);
            assert_eq!(estimate.appends_per_second, 20);
            assert_eq!(estimate.grouping.unwrap().submits_per_batch_milli, 2_000);
            second.await.unwrap();

            let large = vec![Record::plain(
                vec![0u8; crate::append_capacity::MIN_INFLIGHT_BYTES as usize],
                [9; 32],
            )];
            let full = writer.send(Lsn(at.0 + 3), large, AppendKind::Other, Arc::clone(&verifier)).await.unwrap();
            assert!(matches!(writer.send(Lsn(at.0 + 4), record(), AppendKind::Other, verifier).await, Err(WriteError::Definite(Refusal::Busy))));
            assert!(!writer.room().await);
            full.await.unwrap();
            assert_eq!(capacity.try_totals(), Some(crate::append_capacity::AppendTotals {
                groups: 3, overlapping_groups: 1, submit_groups: 1, submits: 2, elapsed: Duration::from_millis(400),
            }));
        });
    }

    #[test]
    fn claimed_batches_release_seat_slots_before_ordered_observation() {
        use crate::segment_log::{Claim, SealedRows, SeatedLog, SegmentLog};
        use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};

        let det = DeterministicEffects::new(Seed(0), FaultPlan::empty()).unwrap();
        let clock = Arc::clone(det.effects().monotonic());
        det.block_on(async move {
            let (world, handle, capability) = hot_writer().await;
            let db = capability.segment().db();
            let scope = logkeeper_contract::Scope { cell: db.cell.clone(), pool: db.pool.clone() };
            let database = uuid::Uuid::from_u128(db.db.0);
            let log = {
                let world = world.lock().unwrap();
                crate::PoolLog::over(clock.clone(), Arc::new(handle), world.segment_keys(), world.identities(), crate::CellLimits::TEST_DEFAULT, scope)
                    .database(database)
            };
            let capacity = Arc::new(AppendCapacity::new(NonZeroUsize::new(2).unwrap(), Arc::clone(&clock)));
            let delayed = DelayedAck(capability, Arc::clone(&clock), |offset| {
                Duration::from_millis(if offset == 1 { 100 } else { 10 })
            });
            let now = Arc::clone(&clock);
            let writer = Seat::new(Box::new(delayed), Vec::new(), move || now.now().into_std())
                .with_append_capacity(Some(Arc::clone(&capacity)));
            let base = writer.segment().genesis.base;
            writer.append(base, record(), AppendKind::Other, Arc::clone(&log.verifier)).await.unwrap();
            let witnessed = Arc::new(crate::WitnessedTime::new());
            let segment = SegmentLog::aligned(database, logkeeper_contract::Replication::Standard).seated(SeatedLog {
                log, writer: Arc::new(writer), epoch: rtdb_value::coord::WriterEpoch(1), witnessed: Arc::clone(&witnessed),
            });
            let send = |offset: u64| segment.send(SealedRows::raw(vec![(Lsn(base.0 + offset), record().pop().unwrap())]), AppendKind::Submits);
            let Claim::Sent(first) = send(1).await.unwrap() else { panic!("first slot") };
            let Claim::Sent(second) = send(2).await.unwrap() else { panic!("second slot") };
            assert!(matches!(send(3).await, Ok(Claim::Busy)));
            let (first, second) = futures::join!(first.complete(), second.complete());
            assert_eq!(capacity.try_totals().unwrap().submit_groups, 2);
            assert!(segment.seat().unwrap().writer.room().await);
            assert_eq!(witnessed.latest(), None);
            clock.sleep(Duration::from_millis(5)).await;
            assert!(first.observation_delay() >= Duration::from_millis(5));
            assert!(second.observation_delay() > first.observation_delay());
            assert_eq!(first.observe().unwrap().head, Lsn(base.0 + 1));
            assert_eq!(second.observe().unwrap().head, Lsn(base.0 + 2));
            let folded = witnessed.unfolded(Lsn(base.0 + 3));
            assert_eq!(folded.iter().map(|w| w.through).collect::<Vec<_>>(), [Lsn(base.0 + 1), Lsn(base.0 + 2)]);
        });
    }

    #[test]
    fn split_append_refills_a_two_slot_seat_before_draining_the_prefix() {
        use crate::segment_log::{Claim, SealedRows, SeatedLog, SegmentLog, commitment::StoredFrame};
        use rtdb_history::frame_header::{ContinuingHeader, ContinuingTime, FrameHeader, FrameOpening};

        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(0),
            rtdb_effects::deterministic::FaultPlan::empty(),
        ).unwrap();
        let clock = Arc::clone(det.effects().monotonic());
        det.block_on(async move {
            let (world, handle, capability) = hot_writer().await;
            let db = capability.segment().db();
            let scope = logkeeper_contract::Scope { cell: db.cell.clone(), pool: db.pool.clone() };
            let database = uuid::Uuid::from_u128(db.db.0);
            let log = {
                let world = world.lock().unwrap();
                crate::PoolLog::over(clock.clone(), Arc::new(handle), world.segment_keys(), world.identities(), crate::CellLimits::TEST_DEFAULT, scope)
                    .database(database)
            };
            let capacity = Arc::new(AppendCapacity::new(NonZeroUsize::new(2).unwrap(), Arc::clone(&clock)));
            let delayed = DelayedAck(capability, Arc::clone(&clock), |offset| {
                Duration::from_millis(if offset == 1 + logkeeper_contract::MAX_APPEND_RECORDS as u64 { 150 } else { 100 })
            });
            let writer = Seat::new(Box::new(delayed), Vec::new(), std::time::Instant::now)
                .with_append_capacity(Some(Arc::clone(&capacity)));
            let header = FrameHeader::Continuing(ContinuingHeader {
                segment: writer.segment().id, idle_rounds: Vec::new(), time: ContinuingTime::Untimed,
                coordinates: Default::default(), digest: [3; 32], commitment: None,
            });
            let opening = FrameOpening { header, record_leaf: [7; 32] };
            let commitment = opening.commitment().unwrap();
            let stored = StoredFrame { opening, ciphertext: b"frame" }.encode().unwrap();
            let base = writer.segment().genesis.base;
            let split_bytes = stored.len() * logkeeper_contract::MAX_APPEND_RECORDS;
            writer.append(base, vec![Record::plain(vec![0u8; split_bytes], [1; 32])], AppendKind::Other, Arc::clone(&log.verifier))
                .await.unwrap();
            assert_eq!(capacity.pipeline_depth().get(), 2);
            assert!(capacity.in_flight_byte_budget() > split_bytes as u64);
            let segment = SegmentLog::aligned(database, logkeeper_contract::Replication::Standard).seated(SeatedLog {
                log, writer: Arc::new(writer), epoch: rtdb_value::coord::WriterEpoch(1), witnessed: Arc::default(),
            });
            let count = 2 * logkeeper_contract::MAX_APPEND_RECORDS as u64 + 1;
            let records = (1..=count).map(|i| (Lsn(base.0 + i), Record::plain(stored.clone(), commitment))).collect();
            let records = SealedRows::raw(records);
            let started = clock.now();
            let Claim::Sent(pending) = segment.send(records, AppendKind::Submits).await.unwrap() else { panic!("idle seat") };
            assert!(pending.holds());
            assert_eq!(pending.await.unwrap().head, Lsn(base.0 + count));
            assert!(clock.now() - started < Duration::from_millis(250));
            let totals = capacity.try_totals().unwrap();
            assert_eq!((totals.submit_groups, totals.submits, totals.overlapping_groups), (3, count, 2));
        });
    }

    #[test]
    fn an_attributed_seat_counts_its_appends_for_the_logical_database() {
        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(0),
            rtdb_effects::deterministic::FaultPlan::empty(),
        ).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        det.block_on(async move {
            let (world, _, capability) = hot_writer().await;
            let verifier = identities(&world);
            let physical = capability.segment().genesis.db.db.0;
            let logical = uuid::Uuid::from_u128(physical ^ 0xA5A5);
            let capacity = Arc::new(AppendCapacity::new(std::num::NonZeroUsize::new(4).unwrap(), Arc::clone(&monotonic)));
            let now = {
                let monotonic = Arc::clone(&monotonic);
                move || monotonic.now().into_std()
            };
            let writer = Seat::new(capability, Vec::new(), now)
                .with_append_capacity(Some(Arc::clone(&capacity))).attributed_to(Some(logical));
            let at = writer.segment().genesis.base;
            writer.send(at, record(), AppendKind::Submits, verifier).await.unwrap().await.unwrap();
            let demand = capacity.demand();
            assert_eq!(demand.total, 1);
            assert_eq!(demand.heaviest, [(logical.as_u128(), 1)], "the append is demand on the logical database");
            assert!(demand.heaviest.iter().all(|(database, _)| *database != physical), "never on the shard's own database");
        });
    }

    #[test]
    fn a_delayed_ack_cannot_restart_the_head_lease_at_receipt() {
        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(0),
            rtdb_effects::deterministic::FaultPlan::empty(),
        ).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        det.block_on(async move {
            let (world, _, capability) = hot_writer().await;
            let verifier = identities(&world);
            let now = {
                let monotonic = Arc::clone(&monotonic);
                move || monotonic.now().into_std()
            };
            let lease = Arc::clone(&monotonic);
            let writer = Seat::new(Box::new(DelayedAck(capability, monotonic, |_| Duration::from_millis(100))), Vec::new(), now)
                .with_lease_clock(lease, Q, || RATE);
            writer.append(writer.segment().genesis.base, record(), AppendKind::Other, verifier).await.unwrap();
            assert!(!writer.has_head_lease());
        });
    }

    #[test]
    fn a_head_lease_requires_an_acknowledged_record_on_the_current_segment() {
        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(0),
            rtdb_effects::deterministic::FaultPlan::empty(),
        ).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        det.block_on(async move {
            let (world, log, capability) = hot_writer().await;
            let verifier = identities(&world);
            let now = {
                let monotonic = Arc::clone(&monotonic);
                move || monotonic.now().into_std()
            };
            let lease = Arc::clone(&monotonic);
            let writer = Seat::new(capability, Vec::new(), now).with_lease_clock(lease, Q, || RATE);
            let segment = writer.segment();
            assert!(!writer.has_head_lease());

            writer.append(segment.genesis.base, record(), AppendKind::Other, Arc::clone(&verifier)).await.unwrap();
            assert!(writer.has_head_lease());
            // Logkeeper's rule gives up ceil(q / 500) + 1 ms of the window: 1.2 ms of 100 ms.
            monotonic.sleep(Duration::from_millis(98)).await;
            assert!(writer.has_head_lease());
            monotonic.sleep(Duration::from_millis(1)).await;
            assert!(!writer.has_head_lease());

            writer.roll(segment.id, None).await.unwrap();
            let segment = writer.segment();
            assert!(!writer.has_head_lease());
            writer.append(segment.genesis.base, record(), AppendKind::Other, verifier).await.unwrap();
            assert!(writer.has_head_lease());
            Maintenance::fence(&log, &segment).await.unwrap();
            assert_eq!(writer.unfenced(&log).await, Ok(false));
            assert!(!writer.has_head_lease());
        });
    }

    #[test]
    fn widening_the_issuing_logs_rate_shortens_an_existing_lease() {
        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(0),
            rtdb_effects::deterministic::FaultPlan::empty(),
        ).unwrap();
        let clock = Arc::clone(det.effects().monotonic());
        det.block_on(async move {
            let (world, handle, capability) = hot_writer().await;
            let mut log = database_log(&world, handle, capability.segment().db());
            log.monotonic = Arc::clone(&clock);
            let ticks = Arc::clone(&clock);
            let observed = log.observe_head().await.unwrap();
            let writer = Seat::leased(&log, &observed, capability, Vec::new(), move || ticks.now().into_std()).unwrap();
            assert!(!writer.accepts_epoch(observed.writer_epoch.0.wrapping_add(1)));
            writer.append(writer.segment().genesis.base, record(), AppendKind::Other, identities(&world)).await.unwrap();
            // A sleep ends on a whole millisecond, which is past the end of both leases.
            tokio::time::advance(Duration::from_micros(98_500)).await;
            assert!(writer.has_head_lease());
            log.widen_policy_floor(logkeeper_contract::ClockBounds::new(500_000, 1_500_000, 5_000).unwrap());
            assert!(!writer.has_head_lease());
        });
    }

    /// Scenario 7 (keeper clocks): the lease judges the acknowledging keepers' quiet windows on the rate they signed on
    /// that acknowledgement, not on the pool's envelope, so a keeper signing a wider rate than any round has shown
    /// shortens it at once. At 500 + 500 ppm a 100 ms window still leases at 98.5 ms (through 98.9 ms); at 500 + 5_000
    /// ppm it lapsed at 98.45 ms. Control: the same schedule with the default signed rate keeps the lease, as the
    /// pre-Phase 17 seat (`has_head_lease_with_rate` over `fleet_clock_bounds`) did for both.
    #[test]
    fn a_wider_signed_keeper_rate_shortens_the_head_lease() {
        for (signed_rate, leased) in [(logkeeper_contract::DEFAULT_MAX_RATE_PPM, true), (5_000, false)] {
            let det = rtdb_effects::deterministic::DeterministicEffects::new(
                rtdb_effects::deterministic::Seed(0),
                rtdb_effects::deterministic::FaultPlan::empty(),
            ).unwrap();
            let monotonic = Arc::clone(det.effects().monotonic());
            det.block_on(async move {
                let (world, _, capability) = hot_writer().await;
                let signed = logkeeper_contract::ClockBounds::new(500_000, 1_500_000, signed_rate).unwrap();
                world.lock().unwrap().set_clock_bounds(signed);
                let verifier = identities(&world);
                let now = {
                    let monotonic = Arc::clone(&monotonic);
                    move || monotonic.now().into_std()
                };
                let lease = Arc::clone(&monotonic);
                let writer = Seat::new(capability, Vec::new(), now).with_lease_clock(lease, Q, || RATE);
                writer.append(writer.segment().genesis.base, record(), AppendKind::Other, verifier).await.unwrap();
                assert!(writer.has_head_lease());
                // A sleep ends on a whole millisecond, which is past the end of both leases.
                tokio::time::advance(Duration::from_micros(98_500)).await;
                assert_eq!(writer.has_head_lease(), leased, "keepers signed {signed_rate} ppm");
            });
        }
    }

    /// N-K: a holder fence that reaches Logkeeper's `fence_recover` while this seat still holds its capability (here a
    /// maintenance fence of the current segment; equally a seal over the `Hot` head) ends the head lease before the fence
    /// can land, with no withdrawal and no write hold of the capability: the writer is broken `Fenced` before its proof
    /// exists, and the lease reads that last.
    #[test]
    fn a_holder_fence_on_any_path_ends_the_head_lease_without_a_withdrawal() {
        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(0),
            rtdb_effects::deterministic::FaultPlan::empty(),
        ).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        det.block_on(async move {
            let (world, log, capability) = hot_writer().await;
            let verifier = identities(&world);
            let now = {
                let monotonic = Arc::clone(&monotonic);
                move || monotonic.now().into_std()
            };
            let lease = Arc::clone(&monotonic);
            let writer = Seat::new(capability, Vec::new(), now).with_lease_clock(lease, Q, || RATE);
            let segment = writer.segment();
            writer.append(segment.genesis.base, record(), AppendKind::Other, verifier).await.unwrap();
            assert!(writer.has_head_lease());
            Maintenance::fence(&log, &segment).await.expect("the holder's own fence lands at once");
            assert!(writer.holds().await, "nothing withdrew the capability");
            assert!(!writer.stand().fence_seen(), "no call on the seat has observed the fence yet");
            assert!(!writer.has_head_lease(), "the broken writer ended the lease before its proof left");
        });
    }

    /// A clock whose host was suspended for this many milliseconds: only the reading through suspend counts them.
    struct Suspended(Arc<dyn Monotonic>, Arc<std::sync::atomic::AtomicU64>);

    impl Monotonic for Suspended {
        fn now(&self) -> bijection_effects::Tick { self.0.now() }

        fn sleep_until(&self, deadline: bijection_effects::Tick) -> bijection_effects::Pause<'_> {
            self.0.sleep_until(deadline)
        }

        fn yield_now(&self) -> bijection_effects::Pause<'_> { self.0.yield_now() }

        fn cooperate(&self) -> bijection_effects::Pause<'_> { self.0.cooperate() }

        fn through_suspend(&self) -> Option<Duration> {
            let suspended = Duration::from_millis(self.1.load(std::sync::atomic::Ordering::SeqCst));
            self.0.through_suspend().map(|elapsed| elapsed + suspended)
        }
    }

    /// A host suspend stops the scheduling clock but not the lease clock. A writer that resumes after its keepers'
    /// quiet window has passed holds no head lease, though its ticks say almost nothing elapsed: a successor may have
    /// fenced and committed meanwhile. Control: on the scheduling clock alone the lease would still hold.
    #[test]
    fn a_suspend_longer_than_the_quiet_window_ends_the_head_lease() {
        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(0),
            rtdb_effects::deterministic::FaultPlan::empty(),
        ).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        det.block_on(async move {
            let (world, _, capability) = hot_writer().await;
            let verifier = identities(&world);
            let now = {
                let monotonic = Arc::clone(&monotonic);
                move || monotonic.now().into_std()
            };
            let suspended = Arc::new(std::sync::atomic::AtomicU64::new(0));
            let lease = Arc::new(Suspended(Arc::clone(&monotonic), Arc::clone(&suspended)));
            let writer = Seat::new(capability, Vec::new(), now).with_lease_clock(lease, Q, || RATE);
            let sent = monotonic.now().into_std();
            writer.append(writer.segment().genesis.base, record(), AppendKind::Other, verifier).await.unwrap();
            assert!(writer.has_head_lease());
            suspended.store(200, std::sync::atomic::Ordering::SeqCst);
            assert!(monotonic.now().into_std() < sent + Duration::from_millis(100), "the ticks did not move");
            assert!(!writer.has_head_lease(), "the suspend ended the lease");
            suspended.store(0, std::sync::atomic::Ordering::SeqCst);
            assert!(!writer.has_head_lease(), "a rollback above the send cannot revive the lease");
            suspended.store(201, std::sync::atomic::Ordering::SeqCst);
            assert!(!writer.has_head_lease());
        });
    }

    /// Absent evidence of elapsed time through a suspend never grants a lease: the seat answers reads by confirmation.
    #[test]
    fn a_seat_without_a_lease_clock_holds_no_head_lease() {
        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(0),
            rtdb_effects::deterministic::FaultPlan::empty(),
        ).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        det.block_on(async move {
            let (world, _, capability) = hot_writer().await;
            let verifier = identities(&world);
            let writer = Seat::new(capability, Vec::new(), move || monotonic.now().into_std());
            writer.append(writer.segment().genesis.base, record(), AppendKind::Other, verifier).await.unwrap();
            assert!(!writer.has_head_lease());
        });
    }

    /// A capability whose reseal Logkeeper refuses before it sends any fence, handing it back.
    struct RefusingReseal(Box<dyn Writer>);

    impl Writer for RefusingReseal {
        fn segment(&self) -> &SegmentRef { self.0.segment() }
        fn installed_head(&self) -> &Versioned<Head> { self.0.installed_head() }
        fn stamps(&self) -> logkeeper_contract::BoxFuture<'_, ReadResult<logkeeper_contract::Stamps>> { self.0.stamps() }
        fn settle_live(&self) -> BoxFuture<'_, WriteResult<LiveSettlement>> { self.0.settle_live() }
        fn append_with_ceiling(&self, at: Lsn, records: Vec<Record>, max_wall_us: Option<i64>, start: LeaseStart) -> WriteResult<Pending> { self.0.append_with_ceiling(at, records, max_wall_us, start) }
        fn ready(&self) -> BoxFuture<'_, ()> { self.0.ready() }
        fn checkpoint(&self, through: Lsn, root: Digest32, last_masking: Lsn) -> ReadResult<Checkpoint> {
            self.0.checkpoint(through, root, last_masking)
        }
        fn committed_seal(&self, through: Lsn) -> ReadResult<BatchSeal> { self.0.committed_seal(through) }
        fn committed_seal_holding(&self, at: Lsn) -> ReadResult<BatchSeal> { self.0.committed_seal_holding(at) }
        fn crowded(&self) -> bool { self.0.crowded() }
        fn needs_reseal(&self) -> bool { true }
        fn reseal(self: Box<Self>, _checkpoint: Option<Checkpoint>) -> BoxFuture<'static, Result<Box<dyn Writer>, ResealFailed>> {
            Box::pin(async move {
                Err(ResealFailed { error: WriteError::Definite(Refusal::Unreachable), writer: Some(self as Box<dyn Writer>) })
            })
        }
    }

    /// A capability whose reseal finds a fencer's seal landed first: another node fences its segment and wins the head
    /// CAS between the seat's `unfenced` check and its reseal.
    struct FencerSealsFirst {
        inner: Box<dyn Writer>,
        fencer: MemoryLog,
    }

    impl Writer for FencerSealsFirst {
        fn segment(&self) -> &SegmentRef { self.inner.segment() }
        fn installed_head(&self) -> &Versioned<Head> { self.inner.installed_head() }
        fn stamps(&self) -> logkeeper_contract::BoxFuture<'_, ReadResult<logkeeper_contract::Stamps>> { self.inner.stamps() }
        fn settle_live(&self) -> BoxFuture<'_, WriteResult<LiveSettlement>> { self.inner.settle_live() }
        fn append_with_ceiling(&self, at: Lsn, records: Vec<Record>, max_wall_us: Option<i64>, start: LeaseStart) -> WriteResult<Pending> { self.inner.append_with_ceiling(at, records, max_wall_us, start) }
        fn ready(&self) -> BoxFuture<'_, ()> { self.inner.ready() }
        fn checkpoint(&self, through: Lsn, root: Digest32, last_masking: Lsn) -> ReadResult<Checkpoint> {
            self.inner.checkpoint(through, root, last_masking)
        }
        fn committed_seal(&self, through: Lsn) -> ReadResult<BatchSeal> { self.inner.committed_seal(through) }
        fn committed_seal_holding(&self, at: Lsn) -> ReadResult<BatchSeal> { self.inner.committed_seal_holding(at) }
        fn crowded(&self) -> bool { self.inner.crowded() }
        fn needs_reseal(&self) -> bool { self.inner.needs_reseal() }
        fn reseal(self: Box<Self>, checkpoint: Option<Checkpoint>) -> BoxFuture<'static, Result<Box<dyn Writer>, ResealFailed>> {
            Box::pin(async move {
                let db = self.inner.segment().db().clone();
                let head = logkeeper_contract::HeadReads::head(&self.fencer, &db).await.unwrap().expect("a head");
                match self.fencer.seal(logkeeper_contract::SealEnvelope::new(&db, head.version, Next::Hot { checkpoint: None, last_allowed: None })).await.expect("the fencer's seal wins") {
                    Sealed::Hot { .. } => {}
                    Sealed::Settled(head) => panic!("a failover installs a segment, not {head:?}"),
                }
                self.inner.reseal(checkpoint).await
            })
        }
    }

    #[test]
    fn a_writer_rolls_within_the_roll_lead_of_its_segments_lifetime() {
        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(0),
            rtdb_effects::deterministic::FaultPlan::empty(),
        ).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        det.block_on(async move {
            let (_world, _log, writer) = hot_writer().await;
            let before = tokio::time::Instant::from_std(monotonic.now().into_std());
            let now = {
                let monotonic = Arc::clone(&monotonic);
                move || monotonic.now().into_std()
            };
            let writer = Seat::new(writer, Vec::new(), now).rolling_within(Duration::from_millis(800));
            let lead = Duration::from_millis(600);
            assert!((before + lead..=tokio::time::Instant::from_std(monotonic.now().into_std()) + lead).contains(&writer.roll_due()), "the roll is due one lead before its lifetime");
            assert!(!writer.needs_reseal(), "a fresh segment");
            monotonic.sleep(Duration::from_millis(610)).await;
            assert!(writer.needs_reseal(), "within the 200 ms roll lead of its 800 ms lifetime");
        });
    }

    #[tokio::test]
    async fn a_seat_lends_its_segment_key_with_that_segments_tenure_evidence() {
        let (_world, _log, writer) = hot_writer().await;
        let seat = Seat::new(writer, Vec::new(), std::time::Instant::now);
        let segment = seat.segment();
        let (signer, evidence) = seat.tenure().await.unwrap();
        assert_eq!(signer.segment(), segment.id);
        assert_eq!(signer.public_key(), segment.genesis.segment_key);
        let statement = b"recovery certificate";
        assert!(logkeeper_contract::verify_tenure(&signer.public_key(), statement, &signer.sign(statement)));
        assert_eq!(evidence.header, segment.genesis.header());
        assert_eq!(TenureEvidence::decode(&evidence.bytes()).as_ref(), Some(&evidence));

        seat.withdraw().await;
        assert!(seat.tenure().await.is_err(), "a withdrawn seat lends no tenure");
    }

    /// A capability that never has room, as while other writers hold the node's memory.
    struct NeverRoomy(Box<dyn Writer>);

    impl Writer for NeverRoomy {
        fn segment(&self) -> &SegmentRef { self.0.segment() }
        fn installed_head(&self) -> &Versioned<Head> { self.0.installed_head() }
        fn stamps(&self) -> logkeeper_contract::BoxFuture<'_, ReadResult<logkeeper_contract::Stamps>> { self.0.stamps() }
        fn settle_live(&self) -> BoxFuture<'_, WriteResult<LiveSettlement>> { self.0.settle_live() }
        fn append_with_ceiling(&self, _: Lsn, _: Vec<Record>, _: Option<i64>, _: LeaseStart) -> WriteResult<Pending> { Err(Refusal::Busy.into()) }
        fn ready(&self) -> BoxFuture<'_, ()> { Box::pin(std::future::pending()) }
        fn checkpoint(&self, through: Lsn, root: Digest32, last_masking: Lsn) -> ReadResult<Checkpoint> {
            self.0.checkpoint(through, root, last_masking)
        }
        fn committed_seal(&self, through: Lsn) -> ReadResult<BatchSeal> { self.0.committed_seal(through) }
        fn committed_seal_holding(&self, at: Lsn) -> ReadResult<BatchSeal> { self.0.committed_seal_holding(at) }
        fn crowded(&self) -> bool { self.0.crowded() }
        fn needs_reseal(&self) -> bool { self.0.needs_reseal() }
        fn reseal(self: Box<Self>, checkpoint: Option<Checkpoint>) -> BoxFuture<'static, Result<Box<dyn Writer>, ResealFailed>> {
            self.0.reseal(checkpoint)
        }
    }

    #[tokio::test]
    async fn a_wait_for_room_holds_up_no_roll_and_no_withdrawal() {
        let limit = Duration::from_secs(5);
        let (_world, _log, writer) = hot_writer().await;
        let seat = Seat::new(Box::new(NeverRoomy(writer)), Vec::new(), std::time::Instant::now);
        let from = seat.segment().id;
        let ((), rolled) = tokio::time::timeout(limit, async { tokio::join!(seat.ready(), seat.roll(from, None)) })
            .await.expect("the wait gives its share up, and ends on the fresh capability");
        rolled.expect("the roll takes the capability");
        assert_ne!(seat.segment().id, from);

        let (world, _log, writer) = hot_writer().await;
        let seat = Seat::new(Box::new(NeverRoomy(writer)), Vec::new(), std::time::Instant::now);
        let base = seat.segment().genesis.base;
        let (room, sent, withdrawn) = tokio::time::timeout(limit, async {
            tokio::join!(seat.room(), seat.append(base, record(), AppendKind::Other, identities(&world)), seat.withdraw())
        }).await.expect("neither wait holds the withdrawal up");
        assert!(!room && withdrawn.is_some());
        assert_eq!(sent.err(), Some(VerifiedAppendError::Write(Refusal::Fenced.into())), "nothing was sent");
    }

    #[tokio::test]
    async fn several_appends_in_flight_land_in_order_and_a_withdrawal_waits_for_them() {
        let (world, _log, writer) = hot_writer().await;
        let verifier = identities(&world);
        let writer = Seat::new(writer, Vec::new(), std::time::Instant::now);
        let base = writer.segment().genesis.base;
        assert!(writer.owes_no_row_above(writer.segment().genesis.predecessor_end()).is_some());
        let first = writer.send(base, record(), AppendKind::Other, Arc::clone(&verifier)).await.expect("the first claim");
        let second = writer.send(Lsn(base.0 + 1), record(), AppendKind::Other, verifier).await.expect("a second claim with the first in flight");
        assert_eq!((first.at(), second.at(), second.last()), (base, Lsn(base.0 + 1), Lsn(base.0 + 1)));
        assert!(writer.owes_no_row_above(second.last()).is_none(), "an append in flight may be stored at any moment");
        assert!(tokio::time::timeout(Duration::ZERO, writer.withdraw()).await.is_err(),
            "the capability is shared with every append in flight");
        assert_eq!(first.await.map(|appended| appended.end()), Ok(base));
        assert_eq!(second.await.map(|appended| appended.end()), Ok(Lsn(base.0 + 1)));
        assert!(writer.withdraw().await.is_some(), "a withdrawal goes ahead once every outcome returned");
        assert!(writer.owes_no_row_above(base).is_none(), "a withdrawn seat still owes the row it stored last");
        assert!(writer.owes_no_row_above(Lsn(base.0 + 1)).is_some());
        let reader = Seat::reading(writer.segment(), Vec::new(), std::time::Instant::now);
        assert!(reader.owes_no_row_above(Lsn(u64::MAX)).is_none(), "a reader does not know what its segment's writer appends");
    }

    async fn faulted_writer() -> (Arc<dyn EvidenceVerifier>, Arc<logkeeper_testkit::FaultLog<MemoryLog>>, Box<dyn Writer>) {
        let world = MemoryLog::world(Duration::from_millis(100));
        let verifier = world.lock().unwrap().identities();
        let (cell, pool) = (CellId::new("cell").unwrap(), logkeeper_testkit::test_pool("pool"));
        let log = MemoryLog::handle(&world, [1; 32], NodeId(1), cell.clone(), pool.clone(), Arc::new(NoRoots));
        let faults = Arc::new(logkeeper_testkit::FaultLog::new(log));
        let db = logkeeper_contract::DbRef { cell, pool, db: DbId(7) };
        let born = faults.birth(&db, logkeeper_contract::Birth::empty(db.db, bytes::Bytes::from_static(b"root"))).await.unwrap();
        match faults.seal(logkeeper_contract::SealEnvelope::new(&db, born.version, Next::Hot { checkpoint: None, last_allowed: None })).await.unwrap() {
            Sealed::Hot { writer, .. } => (verifier, faults, writer),
            Sealed::Settled(head) => panic!("a wake returns the writer, not {head:?}"),
        }
    }

    #[tokio::test]
    async fn a_definite_failure_fails_every_later_append_in_flight_and_the_position_rewinds_to_it() {
        let (verifier, faults, writer) = faulted_writer().await;
        let writer = Seat::new(writer, Vec::new(), std::time::Instant::now);
        let base = writer.segment().genesis.base;
        faults.inject(logkeeper_testkit::LogCall::Append, WriteError::Definite(Refusal::Unreachable));
        let failed = writer.send(base, record(), AppendKind::Other, Arc::clone(&verifier)).await.expect("claimed");
        let behind = writer.send(Lsn(base.0 + 1), record(), AppendKind::Other, Arc::clone(&verifier)).await.expect("claimed behind it");
        assert_eq!(failed.await, Err(VerifiedAppendError::Write(WriteError::Definite(Refusal::Unreachable))));
        assert!(matches!(behind.await, Err(VerifiedAppendError::Write(WriteError::Definite(_)))),
            "a later append fails definitely behind a definite failure");
        assert!(!writer.needs_reseal(), "nothing was sent, so the capability stands");
        assert!(writer.owes_no_row_above(writer.segment().genesis.predecessor_end()).is_some(), "a definite failure stored nothing");
        assert_eq!(writer.append(base, record(), AppendKind::Other, verifier).await.map(|appended| appended.end()), Ok(base),
            "sent again from the rewound position");
    }

    #[tokio::test]
    async fn an_unknown_outcome_makes_every_later_append_in_flight_unknown() {
        let (verifier, faults, writer) = faulted_writer().await;
        let writer = Seat::new(writer, Vec::new(), std::time::Instant::now);
        let base = writer.segment().genesis.base;
        faults.inject(logkeeper_testkit::LogCall::Append, WriteError::unknown(logkeeper_contract::UnknownCause::Keepers));
        let unknown = writer.send(base, record(), AppendKind::Other, Arc::clone(&verifier)).await.expect("claimed");
        let behind = writer.send(Lsn(base.0 + 1), record(), AppendKind::Other, verifier).await.expect("claimed behind it");
        assert!(matches!(unknown.await, Err(VerifiedAppendError::Write(WriteError::Unknown(_)))));
        assert!(matches!(behind.await, Err(VerifiedAppendError::Write(WriteError::Unknown(_)))),
            "a later append is unknown behind an unknown one");
        assert!(writer.owes_no_row_above(Lsn(u64::MAX)).is_none(), "a lost append is owed at every position");
    }

    #[tokio::test]
    async fn a_withdrawn_writer_hands_out_its_capability_once_and_then_appends_nothing() {
        let (world, _log, writer) = hot_writer().await;
        let verifier = identities(&world);
        let writer = Seat::new(writer, Vec::new(), std::time::Instant::now);
        let segment = writer.segment();
        let taken = writer.withdraw().await.expect("the capability");
        assert_eq!(taken.segment().id, segment.id);
        assert!(writer.withdraw().await.is_none(), "one capability, taken once");
        let at = Lsn(segment.genesis.base.0);
        assert_eq!(writer.append(at, record(), AppendKind::Other, verifier).await, Err(VerifiedAppendError::Write(WriteError::Definite(Refusal::Fenced))));
        assert!(!writer.needs_reseal(), "a withdrawn writer is resealed by whoever took its capability");
    }

    #[tokio::test]
    async fn a_seat_whose_append_was_answered_as_equivocation_never_rolls_in_place() {
        let (world, log, writer) = hot_writer().await;
        let verifier = identities(&world);
        let writer = Seat::new(writer, Vec::new(), std::time::Instant::now);
        let segment = writer.segment();
        world.lock().unwrap().forge_resign(segment.id);
        let records = vec![Record::plain(bytes::Bytes::from_static(b"a"), [0; 32]), Record::plain(bytes::Bytes::from_static(b"b"), [0; 32])];
        let refused = writer.append(segment.genesis.base, records, AppendKind::Other, verifier).await;
        assert!(matches!(&refused, Err(VerifiedAppendError::Write(WriteError::Definite(Refusal::Equivocated { held: Some(_), .. })))), "{refused:?}");
        assert!(writer.needs_reseal(), "the capability is compromised");
        assert_eq!(writer.unfenced(&log).await, Ok(false), "it seals onward by teardown");
    }

    #[tokio::test]
    async fn a_roll_in_place_keeps_the_seat_writing_and_its_old_segment_joins_the_tail() {
        let (world, log, writer) = hot_writer().await;
        let verifier = identities(&world);
        let writer = Seat::new(writer, Vec::new(), std::time::Instant::now);
        let old = writer.segment();
        let first = writer.append(old.genesis.base, record(), AppendKind::Other, Arc::clone(&verifier)).await.expect("an append on the old segment").end();

        assert_eq!(writer.roll(old.id, None).await, Ok(first), "the roll recovers the old segment's end");
        let stand = writer.stand();
        assert_ne!(stand.segment.id, old.id, "on a fresh segment");
        assert_eq!(stand.segment.genesis.base, Lsn(first.0 + 1));
        assert_eq!(stand.tail.iter().map(|segment| segment.id).collect::<Vec<_>>(), vec![old.id]);
        assert_eq!(stand.floor(), old.genesis.base, "reads still reach the old segment");
        let Some(Head::Hot { segment, .. }) = logkeeper_contract::HeadReads::head(&log, old.db()).await.unwrap().map(|head| head.value) else { panic!("still awake") };
        assert_eq!(segment, stand.segment.id, "the roll's CAS installed the fresh segment");

        assert_eq!(writer.roll(old.id, None).await, Ok(first), "a second roll off the same segment rolls nothing");
        assert_eq!(writer.segment().id, stand.segment.id);
        assert_eq!(writer.append(Lsn(first.0 + 1), record(), AppendKind::Other, verifier).await.map(|appended| appended.end()), Ok(Lsn(first.0 + 1)));
    }

    /// R79 §3.2: what an owner's seat registered with home, and whether home refuses the next registration.
    #[derive(Default)]
    struct Registrations {
        openings: std::sync::Mutex<Vec<SegmentOpening>>,
        refuse: AtomicBool,
    }

    struct Registrar {
        binding: u128,
        registrations: Arc<Registrations>,
    }

    impl SegmentRegistrar for Registrar {
        fn binding(&self) -> u128 { self.binding }

        fn register(&self, opening: SegmentOpening) -> futures::future::BoxFuture<'static, rtdb_value::error::Result<()>> {
            let registrations = Arc::clone(&self.registrations);
            Box::pin(async move {
                if registrations.refuse.load(Ordering::Acquire) {
                    return Err(Anomaly::from_code(crate::errors::LOG_UNAVAILABLE, "home refused the registration"));
                }
                registrations.openings.lock().unwrap().push(opening);
                Ok(())
            })
        }
    }

    /// R79 §3.2 (S2, CR9): an owner's seat sends no frame to a segment home has not registered; once registered under an epoch it
    /// appends, a second registration of the same segment and epoch sends nothing, and the entry names the segment, its genesis and
    /// its base.
    #[tokio::test]
    async fn an_owner_seat_appends_only_to_a_segment_home_registered() {
        let (world, _log, writer) = hot_writer().await;
        let verifier = identities(&world);
        let seat = Seat::new(writer, Vec::new(), std::time::Instant::now).with_segment_registration();
        let segment = seat.segment();
        assert_eq!(seat.append(segment.genesis.base, record(), AppendKind::Other, Arc::clone(&verifier)).await.err(),
            Some(VerifiedAppendError::Write(WriteError::Definite(Refusal::Fenced))),
            "no frame before the registration");
        assert!(!seat.stand().fence_seen(), "nothing was sent, so nothing is fenced");
        let registrations = Arc::new(Registrations::default());
        let registrar = || Arc::new(Registrar { binding: 7, registrations: Arc::clone(&registrations) });
        registrations.refuse.store(true, Ordering::Release);
        assert!(seat.register_segment(registrar()).await.is_err());
        assert_eq!(seat.append(segment.genesis.base, record(), AppendKind::Other, Arc::clone(&verifier)).await.err(),
            Some(VerifiedAppendError::Write(WriteError::Definite(Refusal::Fenced))));
        registrations.refuse.store(false, Ordering::Release);
        seat.register_segment(registrar()).await.unwrap();
        seat.register_segment(registrar()).await.unwrap();
        assert_eq!(*registrations.openings.lock().unwrap(), vec![SegmentOpening {
            segment: segment.id,
            base: segment.genesis.base,
            genesis_digest: segment_genesis_digest(&segment.genesis.bytes()),
        }]);
        assert!(seat.append(segment.genesis.base, record(), AppendKind::Other, Arc::clone(&verifier)).await.is_ok());
        registrations.refuse.store(true, Ordering::Release);
        assert!(seat.register_segment(Arc::new(Registrar { binding: 8, registrations })).await.is_err());
        assert!(!seat.is_registered());
        assert!(matches!(seat.append(Lsn(segment.genesis.base.0 + 1), record(), AppendKind::Other, verifier).await,
            Err(VerifiedAppendError::Write(WriteError::Definite(Refusal::Fenced)))));
    }

    /// R79 §3.2 (S2): a roll in place registers its fresh segment, after the head CAS that installed it and before the seat appends
    /// there; a seat that is no owner's never registers and appends as today (N = 1).
    #[tokio::test]
    async fn a_roll_in_place_registers_the_fresh_segment_before_the_seat_appends_there() {
        let (world, _log, writer) = hot_writer().await;
        let verifier = identities(&world);
        let seat = Seat::new(writer, Vec::new(), std::time::Instant::now).with_segment_registration();
        let registrations = Arc::new(Registrations::default());
        seat.register_segment(Arc::new(Registrar { binding: 7, registrations: Arc::clone(&registrations) })).await.unwrap();
        let old = seat.segment();
        let first = seat.append(old.genesis.base, record(), AppendKind::Other, Arc::clone(&verifier)).await.unwrap().end();
        let replacement = Arc::new(Registrations::default());
        seat.register_segment(Arc::new(Registrar { binding: 7, registrations: Arc::clone(&replacement) })).await.unwrap();
        assert!(replacement.openings.lock().unwrap().is_empty());
        seat.roll(old.id, None).await.unwrap();
        let fresh = seat.segment();
        assert_eq!(*registrations.openings.lock().unwrap(), vec![SegmentOpening::from(&old)]);
        assert_eq!(*replacement.openings.lock().unwrap(), vec![SegmentOpening::from(&fresh)]);
        assert!(seat.is_registered());
        assert!(seat.append(Lsn(first.0 + 1), record(), AppendKind::Other, verifier).await.is_ok());

        let (world, _log, writer) = hot_writer().await;
        let verifier = identities(&world);
        let plain = Seat::new(writer, Vec::new(), std::time::Instant::now);
        assert!(plain.append(plain.segment().genesis.base, record(), AppendKind::Other, verifier).await.is_ok(), "home's seat and N = 1 register nothing");
    }

    /// R79 §3.2 (S2): a roll whose registration home refuses (the seat's epoch was fenced: a zombie) leaves the seat without its
    /// capability: the fresh segment won the CAS but holds no frame and is never registered.
    #[tokio::test]
    async fn a_roll_whose_registration_is_refused_withdraws_the_seat() {
        let (_world, _log, writer) = hot_writer().await;
        let seat = Seat::new(writer, Vec::new(), std::time::Instant::now).with_segment_registration();
        let registrations = Arc::new(Registrations::default());
        seat.register_segment(Arc::new(Registrar { binding: 7, registrations: Arc::clone(&registrations) })).await.unwrap();
        let old = seat.segment();
        registrations.refuse.store(true, Ordering::Release);
        assert_eq!(seat.roll(old.id, None).await.err(), Some(Refusal::Fenced.into()));
        assert!(!seat.holds().await, "the seat holds no capability");
        assert_eq!(registrations.openings.lock().unwrap().len(), 1, "only the first segment was registered");
    }

    #[tokio::test]
    async fn an_expired_append_rolls_the_seat_in_place_and_lands_once_on_the_fresh_segment() {
        let (world, log, writer) = hot_writer().await;
        let verifier = identities(&world);
        world.lock().unwrap().set_max_segment_records(1);
        let writer = Seat::new(writer, Vec::new(), std::time::Instant::now);
        let old = writer.segment();
        let first = writer.append(old.genesis.base, record(), AppendKind::Other, Arc::clone(&verifier)).await.expect("the old segment's one record").end();

        let second = Lsn(first.0 + 1);
        assert_eq!(writer.append(second, record(), AppendKind::Other, verifier).await.map(|appended| appended.end()), Ok(second),
            "the expired batch is sent again on the fresh segment");
        let fresh = writer.segment();
        assert_ne!(fresh.id, old.id);
        assert_eq!(fresh.genesis.base, second);
        assert_eq!(SegmentReads::query(&log, &old).await.unwrap().commit, first, "the old segment holds nothing of the expired batch");
        assert_eq!(SegmentReads::query(&log, &fresh).await.unwrap().commit, second, "the fresh segment holds it once");
    }

    #[tokio::test]
    async fn an_expired_append_stops_after_the_resend_expires() {
        use logkeeper_testkit::LogCall;

        let (verifier, faults, writer) = faulted_writer().await;
        let writer = Seat::new(writer, Vec::new(), std::time::Instant::now);
        let old = writer.segment();
        let at = old.genesis.base;
        let expired = WriteError::Definite(Refusal::Expired);
        faults.inject(LogCall::Append, expired.clone());
        faults.inject(LogCall::Append, expired.clone());

        assert_eq!(writer.append(at, record(), AppendKind::Other, verifier).await, Err(VerifiedAppendError::Write(expired)));
        assert_eq!(faults.pending(LogCall::Append), 0);
        let stand = writer.stand();
        assert_ne!(stand.segment.id, old.id);
        assert_eq!(stand.segment.genesis.base, at);
        assert_eq!(stand.tail.iter().map(|segment| segment.id).collect::<Vec<_>>(), vec![old.id]);
    }

    #[tokio::test]
    async fn an_unknown_append_outcome_returns_without_rolling_or_resending() {
        use logkeeper_testkit::LogCall;

        let (verifier, faults, writer) = faulted_writer().await;
        let writer = Seat::new(writer, Vec::new(), std::time::Instant::now);
        let old = writer.segment();
        let unknown = WriteError::unknown(logkeeper_contract::UnknownCause::Append);
        faults.inject(LogCall::Append, unknown.clone());
        faults.inject(LogCall::Append, WriteError::Definite(Refusal::Expired));

        assert_eq!(writer.append(old.genesis.base, record(), AppendKind::Other, verifier).await, Err(VerifiedAppendError::Write(unknown)));
        assert_eq!(writer.segment().id, old.id);
        assert_eq!(faults.pending(LogCall::Append), 1);
    }

    #[tokio::test]
    async fn a_roll_refused_before_any_fence_leaves_the_seat_writing_its_old_segment() {
        let (world, log, writer) = hot_writer().await;
        let verifier = identities(&world);
        let old = writer.segment().clone();
        let writer = Seat::new(Box::new(RefusingReseal(writer)), Vec::new(), std::time::Instant::now);

        assert_eq!(writer.roll(old.id, None).await, Err(Refusal::Unreachable.into()));
        let stand = writer.stand();
        assert_eq!(stand.segment.id, old.id, "the seat still writes the old segment");
        assert!(stand.tail.is_empty());
        let Some(Head::Hot { segment, .. }) = logkeeper_contract::HeadReads::head(&log, old.db()).await.unwrap().map(|head| head.value) else { panic!("still awake") };
        assert_eq!(segment, old.id, "the head is unchanged");
        assert_eq!(writer.append(old.genesis.base, record(), AppendKind::Other, verifier).await.map(|appended| appended.end()), Ok(old.genesis.base),
            "the capability came back and appends on");
    }

    #[test]
    fn a_tick_roll_keeps_the_seat_writing_loses_nothing_in_flight_and_moves_the_old_segment_to_the_tail() {
        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(0),
            rtdb_effects::deterministic::FaultPlan::empty(),
        ).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        det.block_on(async move {
            let (world, log, writer) = hot_writer().await;
            let verifier = identities(&world);
            let now = {
                let monotonic = Arc::clone(&monotonic);
                move || monotonic.now().into_std()
            };
            let writer = Seat::new(writer, Vec::new(), now).rolling_within(Duration::from_millis(800));
            let old = writer.segment();
            let first = writer.append(old.genesis.base, record(), AppendKind::Other, Arc::clone(&verifier)).await.expect("an append on the old segment").end();
            monotonic.sleep(Duration::from_millis(610)).await;
            assert!(writer.needs_reseal(), "within the roll lead of its lifetime");
            assert_eq!(writer.unfenced(&log).await, Ok(true), "a segment due by its lifetime is unfenced, so it rolls in place");

            let in_flight = Lsn(first.0 + 1);
            let (appended, rolled) = futures::join!(writer.append(in_flight, record(), AppendKind::Other, verifier), writer.roll(old.id, None));
            assert_eq!(appended.map(|appended| appended.end()), Ok(in_flight), "the append in flight lands");
            let end = rolled.expect("the roll");
            let stand = writer.stand();
            assert_ne!(stand.segment.id, old.id, "the seat writes a fresh segment");
            assert_eq!(stand.tail.iter().map(|segment| segment.id).collect::<Vec<_>>(), vec![old.id], "the old segment joins the tail");
            if end == in_flight {
                assert_eq!(SegmentReads::query(&log, &old).await.unwrap().commit, in_flight, "it landed before the roll, on the old segment");
            } else {
                assert_eq!(end, first, "the roll recovered the old segment's end");
                assert_eq!(stand.segment.genesis.base, in_flight);
                assert_eq!(SegmentReads::query(&log, &stand.segment).await.unwrap().commit, in_flight, "it waited for the roll and landed on the fresh segment");
            }
            assert!(!writer.needs_reseal(), "the fresh segment is young");
        });
    }

    #[tokio::test]
    async fn a_settled_segment_keeps_its_predecessors_fence_until_the_prefix_settles() {
        let (world, _, writer) = hot_writer().await;
        let verifier = identities(&world);
        let seat = Seat::new(writer, Vec::new(), std::time::Instant::now);
        let first = seat.segment();
        seat.append(first.genesis.base, record(), AppendKind::Other, Arc::clone(&verifier)).await.unwrap();
        seat.roll(first.id, None).await.unwrap();
        let second = seat.segment();
        seat.append(second.genesis.base, record(), AppendKind::Other, verifier).await.unwrap();
        seat.roll(second.id, None).await.unwrap();

        seat.forget(&[second.id]);
        assert_eq!(seat.stand().tail, vec![first.clone(), second.clone()]);

        seat.forget(&[first.id, second.id]);
        assert!(seat.stand().tail.is_empty());
    }

    #[tokio::test]
    async fn a_keeper_loss_rolls_the_seat_in_place_onto_fresh_members() {
        let (world, log, writer) = hot_writer().await;
        let verifier = identities(&world);
        let writer = Seat::new(writer, Vec::new(), std::time::Instant::now);
        let old = writer.segment();
        let first = writer.append(old.genesis.base, record(), AppendKind::Other, Arc::clone(&verifier)).await.expect("an append on the old segment").end();
        world.lock().unwrap().lose_member(old.id);
        assert!(writer.needs_reseal(), "a degraded segment must roll");
        assert_eq!(writer.unfenced(&log).await, Ok(true), "a lost member fences nothing: the writer is still the writer");

        assert_eq!(writer.roll(old.id, None).await, Ok(first));
        let stand = writer.stand();
        assert_ne!(stand.segment.id, old.id);
        assert_eq!(stand.tail.iter().map(|segment| segment.id).collect::<Vec<_>>(), vec![old.id]);
        assert!(!writer.needs_reseal(), "the fresh members are whole");
        assert_eq!(writer.append(Lsn(first.0 + 1), record(), AppendKind::Other, verifier).await.map(|appended| appended.end()), Ok(Lsn(first.0 + 1)));
    }

    #[tokio::test]
    async fn a_fenced_seat_never_reads_as_unfenced() {
        let (world, log, writer) = hot_writer().await;
        let verifier = identities(&world);
        let writer = Seat::new(writer, Vec::new(), std::time::Instant::now);
        let old = writer.segment();
        Maintenance::fence(&log, &old).await.expect("a fence of the seat's segment");
        assert_eq!(writer.unfenced(&log).await, Ok(false), "the keepers answer the segment fenced");
        assert_eq!(writer.append(old.genesis.base, record(), AppendKind::Other, verifier).await.map(|appended| appended.end()),
            Err(VerifiedAppendError::Write(WriteError::Definite(Refusal::Fenced))));
        assert_eq!(writer.unfenced(&log).await, Ok(false), "an append answered `Fenced` marks the segment too");
    }

    /// A read no quorum answered is neither a fence nor a permit to roll: the seat stays unmarked, and the next read decides.
    #[tokio::test]
    async fn an_unanswered_fence_read_marks_no_fence() {
        let (_verifier, faults, writer) = faulted_writer().await;
        let writer = Seat::new(writer, Vec::new(), std::time::Instant::now);
        faults.inject(logkeeper_testkit::LogCall::Query, WriteError::Definite(Refusal::Unreachable));
        assert_eq!(writer.unfenced(&*faults).await, Err(Refusal::Unreachable));
        assert!(!writer.stand().fence_seen());
        assert!(!writer.needs_reseal(), "an unanswered read forces no roll");

        assert_eq!(writer.unfenced(&*faults).await, Ok(true), "the next read is answered");
        Maintenance::fence(&*faults, &writer.segment()).await.expect("a fence of the seat's segment");
        assert_eq!(writer.unfenced(&*faults).await, Ok(false));
        faults.inject(logkeeper_testkit::LogCall::Query, WriteError::Definite(Refusal::Unreachable));
        assert_eq!(writer.unfenced(&*faults).await, Ok(false), "a fence once seen needs no second read");
        assert_eq!(faults.pending(logkeeper_testkit::LogCall::Query), 1);
    }

    #[tokio::test]
    async fn a_roll_that_loses_the_head_to_a_fencer_after_its_check_is_final_and_loses_nothing() {
        let (world, log, writer) = hot_writer().await;
        let verifier = identities(&world);
        let old = writer.segment().clone();
        let fencer = MemoryLog::handle(&world, [2; 32], NodeId(2), CellId::new("cell").unwrap(), logkeeper_testkit::test_pool("pool"),
            Arc::new(NoRoots));
        world.lock().unwrap().silence([1; 32]);
        let writer = Seat::new(Box::new(FencerSealsFirst { inner: writer, fencer }), Vec::new(), std::time::Instant::now);
        let first = writer.append(old.genesis.base, record(), AppendKind::Other, Arc::clone(&verifier)).await.expect("an append before the check").end();

        assert_eq!(writer.unfenced(&log).await, Ok(true), "the check passes");
        let after_check = Lsn(first.0 + 1);
        assert_eq!(writer.append(after_check, record(), AppendKind::Other, verifier).await.map(|appended| appended.end()), Ok(after_check),
            "an append after the check");
        assert!(matches!(writer.roll(old.id, None).await, Err(RecoveryError::Write(WriteError::Definite(Refusal::HeadMoved { .. })))),
            "the fencer's CAS won");

        assert_eq!(writer.unfenced(&log).await, Ok(false), "a lost CAS marks the seat fenced, so it never rolls in place again");
        assert_eq!(writer.stand().segment.id, old.id, "nothing was installed for the seat");
        let Some(Head::Hot { segment, genesis, .. }) = logkeeper_contract::HeadReads::head(&log, old.db()).await.unwrap().map(|head| head.value)
        else { panic!("the fencer's head is awake") };
        assert_ne!(segment, old.id, "the fencer's head stands");
        assert_eq!(genesis.predecessor_end(), after_check, "the fencer's fence recovered every append, so none is lost");
        assert_eq!(SegmentReads::query(&log, &old).await.unwrap().commit, after_check, "and none was sent again");
    }

    #[tokio::test]
    async fn a_fence_answered_after_the_check_refuses_the_roll_in_place_and_keeps_the_capability() {
        let (world, log, writer) = hot_writer().await;
        let verifier = identities(&world);
        let writer = Seat::new(writer, Vec::new(), std::time::Instant::now);
        let old = writer.segment();
        assert_eq!(writer.unfenced(&log).await, Ok(true), "the check passes");
        Maintenance::fence(&log, &old).await.expect("a fence after the check");
        assert_eq!(writer.append(old.genesis.base, record(), AppendKind::Other, verifier).await.map(|appended| appended.end()),
            Err(VerifiedAppendError::Write(WriteError::Definite(Refusal::Fenced))),
            "a call drained after the check is answered `Fenced`");

        assert_eq!(writer.roll(old.id, None).await, Err(Refusal::Fenced.into()), "no roll in place");
        assert_eq!(writer.stand().segment.id, old.id);
        assert!(writer.holds().await, "the capability stays for the teardown to withdraw");
        let Some(Head::Hot { segment, .. }) = logkeeper_contract::HeadReads::head(&log, old.db()).await.unwrap().map(|head| head.value) else { panic!("still awake") };
        assert_eq!(segment, old.id, "the head is unchanged");
    }

    #[tokio::test]
    async fn seal_hot_verifies_declared_loss_against_predecessor_end_before_becoming_hot() {
        use bytes::Bytes;
        use logkeeper_contract::{Ending, FetchedRoot, LossEvidence, RootBasis, RootFetch, Scope, root_digest};
        use uuid::Uuid;

        #[derive(Default)]
        struct CheckpointRoot(Mutex<Option<FetchedRoot>>);

        impl RootFetch for CheckpointRoot {
            fn fetch_root<'a>(
                &'a self, reference: &'a logkeeper_contract::RootReference,
            ) -> logkeeper_contract::BoxFuture<'a, logkeeper_contract::RootLookup> {
                use logkeeper_contract::RootLookup;
                Box::pin(async move {
                    lock(&self.0).as_ref()
                        .filter(|root| root.reference().as_ref() == Some(reference))
                        .cloned()
                        .map_or(RootLookup::Absent, RootLookup::Found)
                })
            }
        }

        let world = MemoryLog::world(Duration::from_millis(100));
        let scope = Scope { cell: CellId::new("cell").unwrap(), pool: logkeeper_testkit::test_pool("pool") };
        let roots = Arc::new(CheckpointRoot::default());
        let handle = Arc::new(MemoryLog::handle(&world, [1; 32], NodeId(1), scope.cell.clone(), scope.pool.clone(), roots.clone()));
        let identities: Arc<dyn logkeeper_contract::EvidenceVerifier> = world.lock().unwrap().identities();

        let lost_id = Uuid::from_u128(10);
        let child_id = Uuid::from_u128(20);
        let other_id = Uuid::from_u128(30);
        let lost_log = DatabaseLog::over(rtdb_effects::system::monotonic(), Arc::clone(&handle), world.lock().unwrap().segment_keys(), Arc::clone(&identities), crate::CellLimits::TEST_DEFAULT, &scope, lost_id);
        let child_log = lost_log.sibling(child_id);

        // 1. Empty loss successor: refused while predecessor is not ended as lost naming child.
        let lost_born = lost_log.create(Bytes::from_static(b"empty")).await.unwrap();
        let Sealed::Hot { head: lost_hot, writer: lost_writer } = lost_log.seal(lost_born.version, Next::Hot { checkpoint: None, last_allowed: None }).await.unwrap() else {
            panic!("expected hot predecessor");
        };
        let child_born = child_log.create(Bytes::from_static(b"loss-empty")).await.unwrap();
        let predecessor = DatabaseId::from(lost_id);
        assert_eq!(
            Seat::seal_hot(&child_log, &child_born, Some(predecessor)).await.unwrap_err().code,
            crate::errors::LOSS_UNDECLARED,
        );
        assert!(matches!(child_log.head().await.unwrap().value, Head::Cold(..)), "refused acquisition leaves head Cold");

        // Declare loss on predecessor naming child with DurablePoint::Empty.
        let keepers: Vec<_> = lost_writer.segment().genesis.members[..2].iter().map(|m| m.keeper).collect();
        world.lock().unwrap().lose_quorum(lost_writer.segment().id);
        let evidence = LossEvidence { keepers, statement: Bytes::from_static(b"lost") };
        lost_log.seal(lost_hot.version, Next::End(Ending::Lost {
            evidence, durable: None, successor: Some((scope.pool.clone(), child_log.db.db)),
        })).await.unwrap();

        let other_log = lost_log.sibling(other_id);
        let other = other_log.create(Bytes::from_static(b"another child")).await.unwrap();
        assert_eq!(Seat::seal_hot(&other_log, &other, Some(predecessor)).await.unwrap_err().code, crate::errors::LOSS_UNDECLARED);

        // Matching Empty birth succeeds and installs a Hot seat.
        let Sealed::Hot { head: child_hot, .. } = Seat::seal_hot(&child_log, &child_born, Some(predecessor)).await.unwrap().unwrap() else {
            panic!("expected confirmed loss successor to acquire Hot seat");
        };
        assert!(matches!(child_hot.value, Head::Hot { .. }));

        // A later term does not recheck the predecessor.
        tokio::time::sleep(Duration::from_millis(200)).await;
        let Sealed::Hot { head: next_hot, .. } = Seat::seal_hot(&child_log, &child_hot, None).await.unwrap().unwrap() else {
            panic!("expected later term to skip loss check");
        };
        assert!(next_hot.version > child_hot.version);

        // 2. Checkpoint loss successor: checks checkpoint database and through position.
        let cp_lost_id = Uuid::from_u128(40);
        let cp_child_id = Uuid::from_u128(50);
        let cp_lost_log = lost_log.sibling(cp_lost_id);
        let cp_child_log = lost_log.sibling(cp_child_id);
        let cp_born = cp_lost_log.create(Bytes::from_static(b"cp-init")).await.unwrap();
        let Sealed::Hot { head: cp_hot, writer: cp_writer } = cp_lost_log.seal(cp_born.version, Next::Hot { checkpoint: None, last_allowed: None }).await.unwrap() else {
            panic!("expected hot");
        };
        cp_writer.send(Lsn(1), record()).unwrap().await.unwrap();
        let root_bytes = Bytes::from_static(b"cp-root");
        let cp = cp_writer.checkpoint(Lsn(1), root_digest(&root_bytes), Lsn(0)).unwrap();
        *lock(&roots.0) = Some(FetchedRoot {
            bytes: root_bytes, db: cp.db.clone(), through: cp.through, chain: cp.chain,
            basis: RootBasis::Checkpoint(Box::new(cp.clone())),
        });
        let basis = RootBasis::Fork { parent: Box::new(cp.clone()), cap: cp.through };
        let cp_child_born = cp_child_log.adopt_fork(Bytes::from_static(b"cp-child"), basis.clone()).await.unwrap();
        let cp_keepers: Vec<_> = cp_writer.segment().genesis.members[..2].iter().map(|m| m.keeper).collect();
        world.lock().unwrap().lose_quorum(cp_writer.segment().id);
        cp_lost_log.seal(cp_hot.version, Next::End(Ending::Lost {
            evidence: LossEvidence { keepers: cp_keepers, statement: Bytes::from_static(b"lost-cp") },
            durable: Some(cp.clone()),
            successor: Some((scope.pool.clone(), cp_child_log.db.db)),
        })).await.unwrap();

        let cp_seat = Seat::new(cp_writer, Vec::new(), std::time::Instant::now);
        let stand = cp_seat.stand();
        let covered = AppendExpectation::for_records(stand.segment.id, Lsn(1), &record(), None).unwrap();
        let beyond = AppendExpectation::for_records(stand.segment.id, Lsn(2), &record(), None).unwrap();
        assert_eq!(settlement_agrees(&cp_lost_log, &stand, &[RetainedClaim::Uncertain(covered)],
            RecoveryEvidence::Live(Lsn(0))).await, Ok(false));
        assert_eq!(settlement_agrees(&cp_lost_log, &stand, &[RetainedClaim::Uncertain(covered)],
            RecoveryEvidence::Live(Lsn(1))).await, Err(Refusal::Fenced.into()));
        assert_eq!(settlement_agrees(&cp_lost_log, &stand, &[RetainedClaim::Uncertain(beyond)],
            RecoveryEvidence::Live(Lsn(0))).await, Err(Refusal::Fenced.into()));
        assert!(stand.fence_seen());

        let cp_predecessor = DatabaseId::from(cp_lost_id);
        let durable = DurablePoint::Checkpoint(Box::new(cp.clone()));
        let same_lsn_other_root = Checkpoint { root: root_digest(b"other catalog"), ..cp.clone() };
        assert!(!matches_loss_basis(cp_predecessor, &durable, &RootBasis::Empty));
        assert!(!matches_loss_basis(predecessor, &durable, &basis));
        assert!(!matches_loss_basis(cp_predecessor, &durable, &RootBasis::Fork {
            parent: Box::new(same_lsn_other_root), cap: cp.through,
        }));
        assert!(!matches_loss_basis(cp_predecessor, &durable, &RootBasis::Fork {
            parent: Box::new(cp), cap: Lsn(0),
        }));
        assert!(matches!(
            Seat::seal_hot(&cp_child_log, &cp_child_born, Some(cp_predecessor)).await.unwrap().unwrap(),
            Sealed::Hot { .. },
        ));
    }

    #[tokio::test]
    async fn seat_into_withdrawn_and_handoff_consume_capability_and_mark_stand_fenced() {
        let (_world, _log, writer) = hot_writer().await;
        let seat = Seat::new(writer, Vec::new(), std::time::Instant::now);
        let stand = seat.stand();
        assert!(!stand.fence_seen());
        let withdrawn = seat.into_withdrawn().await;
        assert!(withdrawn.is_some());
        assert!(stand.fence_seen());

        let seat2 = Seat::new(withdrawn.unwrap(), Vec::new(), std::time::Instant::now);
        let stand2 = seat2.stand();
        assert!(!stand2.fence_seen());
        let handed = seat2.handoff().await;
        assert!(handed.is_some());
        assert!(stand2.fence_seen());
    }

    /// Paired histories (different segment same tenure vs same-node changed epoch A -> B -> A):
    /// - Across an in-place roll `S1 -> S2`, `Seat::owns_observed_head` accepts both `S1` and `S2`, while
    ///   `matches_observed_head` narrows to active `S2`.
    /// - After A -> B -> A installs a new segment `S3` on the exact same node A and pool, BOTH `owns_observed_head`
    ///   and `observe_head_at` reject `S3` even when `scoped_heads` is `None`.
    #[tokio::test]
    async fn seat_tenure_checks_keep_same_tenure_rolls_and_reject_same_node_reincarnation() {
        use logkeeper_contract::{CellId, NodeId, NoRoots, Scope};
        use logkeeper_testkit::MemoryLog;
        use uuid::Uuid;

        let world = MemoryLog::world(Duration::from_millis(50));
        let scope = Scope { cell: CellId::new("cell").unwrap(), pool: logkeeper_testkit::test_pool("pool") };
        let handle_a = Arc::new(MemoryLog::handle(&world, [1; 32], NodeId(1), scope.cell.clone(), scope.pool.clone(), Arc::new(NoRoots)));
        let handle_b = Arc::new(MemoryLog::handle(&world, [2; 32], NodeId(2), scope.cell.clone(), scope.pool.clone(), Arc::new(NoRoots)));
        let identities: Arc<dyn logkeeper_contract::EvidenceVerifier> = world.lock().unwrap().identities();
        let db_uuid = Uuid::from_u128(0x10_0001);
        let log_a = DatabaseLog::over(rtdb_effects::system::monotonic(), Arc::clone(&handle_a), world.lock().unwrap().segment_keys(), Arc::clone(&identities), crate::CellLimits::TEST_DEFAULT, &scope, db_uuid);
        let log_b = DatabaseLog::over(rtdb_effects::system::monotonic(), Arc::clone(&handle_b), world.lock().unwrap().segment_keys(), Arc::clone(&identities), crate::CellLimits::TEST_DEFAULT, &scope, db_uuid);

        let born = log_a.create(bytes::Bytes::from_static(b"root")).await.unwrap();
        let Sealed::Hot { head: hot1, writer: w1 } = log_a
            .seal(born.version, Next::Hot { checkpoint: None, last_allowed: None })
            .await
            .unwrap()
        else {
            panic!("expected Hot 1");
        };
        let s1 = w1.segment().clone();
        let seat = Seat::new(w1, Vec::new(), std::time::Instant::now);
        let obs1 = crate::scoped_head::HeadObservation::from_parts(hot1, rtdb_value::coord::WriterEpoch(2), HeadVersion(2), Default::default());
        assert!(seat.matches_observed_head(&log_a, &obs1, 2).is_some());
        assert!(seat.owns_observed_head(&log_a, &obs1, 2).is_some());

        // Same-tenure in-place roll S1 -> S2: both S1 and S2 remain owned by this seat's tenure.
        seat.roll(s1.id, None).await.unwrap();
        let s2 = seat.segment();
        assert_ne!(s2.id, s1.id);
        let obs2 = log_a.observe_head().await.unwrap();
        assert!(seat.matches_observed_head(&log_a, &obs2, 2).is_some());
        assert!(seat.owns_observed_head(&log_a, &obs2, 2).is_some());
        assert!(seat.owns_observed_head(&log_a, &obs1, 2).is_some(), "owned rolled segment S1 stays valid for tenure checks");
        assert!(seat.matches_observed_head(&log_a, &obs1, 2).is_none(), "active-segment matcher rejects rolled-off S1");

        // A -> B -> A placement: node B takes over, then node A wins a brand-new tenure S3 in the same pool.
        // The keepers take the fence of another holder once the last word of this writer is a quiet window old.
        tokio::time::sleep(Duration::from_millis(100)).await;
        let Sealed::Hot { head: hot_b, .. } = log_b
            .seal(obs2.head.version, Next::Hot { checkpoint: None, last_allowed: None })
            .await
            .unwrap()
        else {
            panic!("expected Hot B");
        };
        tokio::time::sleep(Duration::from_millis(100)).await;
        let Sealed::Hot { head: hot_a3, .. } = log_a
            .seal(hot_b.version, Next::Hot { checkpoint: None, last_allowed: None })
            .await
            .unwrap()
        else {
            panic!("expected Hot A3");
        };
        let obs_a3 = crate::scoped_head::HeadObservation::from_parts(hot_a3, rtdb_value::coord::WriterEpoch(5), HeadVersion(5), Default::default());
        assert!(seat.owns_observed_head(&log_a, &obs_a3, 2).is_none(), "same-node A -> B -> A reincarnation rejected without scoped heads");
        assert!(seat.matches_observed_head(&log_a, &obs_a3, 2).is_none());
        let (_, owns) = seat.observe_head_at(&log_a, 2).await.unwrap();
        assert!(!owns);
        assert!(seat.stand().fence_seen(), "observing a same-node reincarnation marks the stale stand fenced");
    }

    /// Changed-branch recovery: when `recover_append` loses capability and observes a `Hot` head at the same epoch
    /// whose segment does not chain via `Predecessor::Segment(from)`, it refuses `HeadMoved` and fences the stand.
    #[tokio::test]
    async fn recover_append_rejects_changed_branch_segment_that_does_not_chain_from_previous() {
        use logkeeper_contract::{CellId, DbId, HeadRecord, Heads, NodeId, NoRoots, Scope};
        use logkeeper_testkit::MemoryLog;
        use uuid::Uuid;

        let world = MemoryLog::world(Duration::from_millis(50));
        let scope = Scope { cell: CellId::new("cell").unwrap(), pool: logkeeper_testkit::test_pool("pool") };
        let handle = Arc::new(MemoryLog::handle(&world, [1; 32], NodeId(1), scope.cell.clone(), scope.pool.clone(), Arc::new(NoRoots)));
        let identities: Arc<dyn logkeeper_contract::EvidenceVerifier> = world.lock().unwrap().identities();
        let db_uuid = Uuid::from_u128(0x10_0002);
        let registers = Arc::new(crate::scoped_head::ScopedHeadRegisters::new(Arc::new(logkeeper::MemoryRegisters::new())));
        let log = DatabaseLog::over(rtdb_effects::system::monotonic(), Arc::clone(&handle), world.lock().unwrap().segment_keys(), Arc::clone(&identities), crate::CellLimits::TEST_DEFAULT, &scope, db_uuid);

        let born = log.create(bytes::Bytes::from_static(b"root")).await.unwrap();
        let Sealed::Hot { head: hot1, writer: w1 } = log
            .seal(born.version, Next::Hot { checkpoint: None, last_allowed: None })
            .await
            .unwrap()
        else {
            panic!("expected Hot 1");
        };
        let s1 = w1.segment().clone();
        // Mint a separate segment on an unrelated branch (its predecessor is Empty, NOT Segment(s1.id)).
        let other_db = logkeeper_contract::DbRef { cell: scope.cell.clone(), pool: scope.pool.clone(), db: DbId(0x9999) };
        let other_born = handle.birth(&other_db, logkeeper_contract::Birth::empty(other_db.db, bytes::Bytes::from_static(b"other"))).await.unwrap();
        let Sealed::Hot { writer: w_other, .. } = handle
            .seal(logkeeper_contract::SealEnvelope::new(&other_db, other_born.version, Next::Hot { checkpoint: None, last_allowed: None }))
            .await
            .unwrap()
        else {
            panic!("expected other Hot");
        };
        let mut changed_branch = w_other.segment().genesis.clone();
        changed_branch.db = log.db.clone();
        changed_branch.feed_key = s1.genesis.feed_key.clone();
        let changed_id = changed_branch.id();
        assert_ne!(changed_id, s1.id);

        // Seed scoped_heads directly with `changed_branch` stamped at the same writer_epoch = 2.
        let key = logkeeper::locator::head_key(&log.db);
        let forged_record = HeadRecord {
            db: log.db.clone(),
            feed_key: s1.genesis.feed_key.clone(),
            version: HeadVersion(3),
            nonce: 99,
            annex: crate::head_annex::HeadAnnex::default().encode().unwrap(),
            head: Head::Hot { segment: changed_id, writer: s1.genesis.writer, genesis: changed_branch.clone() },
        };
        let cold = HeadRecord {
            db: log.db.clone(),
            feed_key: s1.genesis.feed_key.clone(),
            version: HeadVersion(1),
            nonce: 1,
            annex: crate::head_annex::HeadAnnex::default().encode().unwrap(),
            head: Head::Cold(logkeeper_contract::ColdImage::empty(bytes::Bytes::from_static(b"root"))),
        };
        let tag1 = logkeeper::HeadRegister::put_if(registers.as_ref(), &key, cold.bytes().into(), logkeeper::Condition::Absent).await.unwrap();
        let rec1 = HeadRecord {
            db: log.db.clone(),
            feed_key: s1.genesis.feed_key.clone(),
            version: HeadVersion(2),
            nonce: 2,
            annex: crate::head_annex::HeadAnnex::default().encode().unwrap(),
            head: Head::Hot { segment: s1.id, writer: s1.genesis.writer, genesis: s1.genesis.clone() },
        };
        let env1 = logkeeper_contract::SealEnvelope::new(&log.db, HeadVersion(1), Next::Hot { checkpoint: None, last_allowed: None });
        logkeeper::HeadRegister::reserve_genesis(registers.as_ref(), &s1.genesis, &tag1, &env1).await.unwrap();
        let tag2 = logkeeper::HeadRegister::put_for_seal(registers.as_ref(), &key, rec1.bytes().into(), logkeeper::Condition::Matches(tag1), &env1).await.unwrap();
        // Force a non-chaining segment under the same epoch directly into the backing store isn't accepted by put_for_seal;
        // verify instead that a seat without capability refuses a changed-branch head (and that hot1 stays distinct).
        let seat = Seat::reading(s1.clone(), Vec::new(), std::time::Instant::now);
        seat.stand().unknown_seen.store(true, Ordering::Release);
        // Replace register head with a non-rolling successor (advancing epoch) OR mismatched predecessor:
        let env_takeover = logkeeper_contract::SealEnvelope::new(&log.db, HeadVersion(2), Next::Hot { checkpoint: None, last_allowed: None });
        logkeeper::HeadRegister::reserve_genesis(registers.as_ref(), &changed_branch, &tag2, &env_takeover).await.unwrap();
        logkeeper::HeadRegister::put_for_seal(registers.as_ref(), &key, forged_record.bytes().into(), logkeeper::Condition::Matches(tag2), &env_takeover).await.unwrap();
        let log = log.pool().with_scoped_heads(registers).database(db_uuid);
        let err = seat.recover_append(&log, s1.id, 2).await.unwrap_err();
        assert!(matches!(err, RecoveryError::Write(WriteError::Definite(Refusal::HeadMoved { .. }))));
        assert!(seat.stand().fence_seen());
        let _ = hot1;
    }

    use super::test_support::{AckRewrite, InterceptAck};

    #[test]
    fn unverified_and_expectation_mismatched_replies_never_extend_lease_or_capacity_and_block_roll() {
        for mode in [0u8, 1, 2, 3] {
            let det = rtdb_effects::deterministic::DeterministicEffects::new(
                rtdb_effects::deterministic::Seed(0),
                rtdb_effects::deterministic::FaultPlan::empty(),
            ).unwrap();
            let monotonic = Arc::clone(det.effects().monotonic());
            det.block_on(async move {
                let (world, _, capability) = hot_writer().await;
                let verifier = identities(&world);
                let script = Arc::new(Mutex::new(std::collections::VecDeque::new()));
                let (wrapped, captured) = InterceptAck::new(capability, Arc::clone(&script));
                let capacity = Arc::new(AppendCapacity::new(NonZeroUsize::new(4).unwrap(), Arc::clone(&monotonic)));
                let now = {
                    let monotonic = Arc::clone(&monotonic);
                    move || monotonic.now().into_std()
                };
                let lease = Arc::clone(&monotonic);
                let seat = Seat::new(Box::new(wrapped), Vec::new(), now)
                    .with_append_capacity(Some(Arc::clone(&capacity)))
                    .with_lease_clock(lease, Q, || RATE);
                let segment = seat.segment();
                let (at, expected_groups) = if mode == 3 {
                    lock(&script).push_back(AckRewrite::Pass);
                    let first = seat.append(segment.genesis.base, record(), AppendKind::Submits, Arc::clone(&verifier)).await.unwrap();
                    assert_eq!(first.end(), segment.genesis.base);
                    let ack_at_first = lock(&captured).pop().expect("captured verified ack at base");
                    // Expire the legitimate first-append head lease before testing wrong-end rejection.
                    monotonic.sleep(Duration::from_millis(100)).await;
                    assert!(!seat.has_head_lease());
                    lock(&script).push_back(AckRewrite::ReplaceWith(ack_at_first));
                    (Lsn(segment.genesis.base.0 + 1), Some(1))
                } else {
                    let action = match mode {
                        0 => AckRewrite::TruncateQuorum,
                        1 => AckRewrite::EmptyReply,
                        _ => AckRewrite::MismatchExpectation,
                    };
                    lock(&script).push_back(action);
                    (segment.genesis.base, None)
                };
                let outcome = seat.send(at, record(), AppendKind::Submits, verifier).await.unwrap().await;
                match mode {
                    0 => assert!(matches!(outcome, Err(VerifiedAppendError::InvalidAck(AppendVerificationError::InsufficientQuorum { .. })))),
                    1 => assert!(matches!(outcome, Err(VerifiedAppendError::InvalidAck(AppendVerificationError::EmptyBatch)))),
                    2 => assert_eq!(outcome, Err(VerifiedAppendError::ExpectationMismatch)),
                    _ => assert_eq!(
                        outcome,
                        Err(VerifiedAppendError::InvalidAck(AppendVerificationError::EndMismatch {
                            expected: at,
                            actual: segment.genesis.base,
                        })),
                    ),
                }
                assert!(seat.stand().unknown_seen());
                assert!(!seat.has_head_lease());
                assert_eq!(capacity.try_totals().map(|totals| totals.groups), expected_groups);
                assert_eq!(seat.roll(segment.id, None).await, Err(WriteError::unknown(UnknownCause::Append).into()));
            });
        }
    }

    #[test]
    fn stale_tail_reply_on_rolled_successor_is_rejected_and_blocks_lease_and_roll() {
        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(0),
            rtdb_effects::deterministic::FaultPlan::empty(),
        ).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        det.block_on(async move {
            let (world, _, capability) = hot_writer().await;
            let verifier = identities(&world);
            let script = Arc::new(Mutex::new(std::collections::VecDeque::from([AckRewrite::Pass])));
            let (wrapped, captured) = InterceptAck::new(capability, Arc::clone(&script));
            let capacity = Arc::new(AppendCapacity::new(NonZeroUsize::new(4).unwrap(), Arc::clone(&monotonic)));
            let now = {
                let monotonic = Arc::clone(&monotonic);
                move || monotonic.now().into_std()
            };
            let lease = Arc::clone(&monotonic);
            let seat = Seat::new(Box::new(wrapped), Vec::new(), now)
                .with_append_capacity(Some(Arc::clone(&capacity)))
                .with_lease_clock(lease, Q, || RATE);

            let s1 = seat.segment();
            assert_eq!(seat.append(s1.genesis.base, record(), AppendKind::Submits, Arc::clone(&verifier)).await.unwrap().end(), s1.genesis.base);
            let s1_ack = lock(&captured).pop().expect("captured verified S1 reply");
            seat.roll(s1.id, None).await.unwrap();
            let s2 = seat.segment();
            assert_ne!(s2.id, s1.id);
            assert!(seat.stand().owns_segment(s1.id));
            assert!(!seat.has_head_lease());

            lock(&script).push_back(AckRewrite::ReplaceWith(s1_ack));
            let err = seat.append(s2.genesis.base, record(), AppendKind::Submits, verifier).await.unwrap_err();
            assert_eq!(
                err,
                VerifiedAppendError::InvalidAck(AppendVerificationError::SegmentMismatch {
                    expected: s2.id,
                    actual: s1.id,
                }),
            );
            assert!(seat.stand().unknown_seen());
            assert!(!seat.has_head_lease());
            assert_eq!(capacity.try_totals().unwrap().groups, 1);
            assert_eq!(seat.roll(s2.id, None).await, Err(WriteError::unknown(UnknownCause::Append).into()));
        });
    }

    #[tokio::test]
    async fn only_cancellation_after_order_retains_the_claim() {
        struct BeforeOrder(AtomicBool);
        impl crate::database_scope::CellWriteFence for BeforeOrder {
            fn check(&self, _: &CellId) -> BoxFuture<'_, ReadResult<()>> {
                if self.0.load(Ordering::Acquire) {
                    Box::pin(std::future::pending())
                } else {
                    Box::pin(std::future::ready(Ok(())))
                }
            }
        }
        let (world, _, writer) = hot_writer().await;
        let gate = Arc::new(BeforeOrder(AtomicBool::new(true)));
        let seat = Seat::new(writer, Vec::new(), std::time::Instant::now).with_cell_write_fence(Some(gate.clone()));
        let stand = seat.stand();
        let at = stand.segment.genesis.base;
        let send = || seat.send(at, record(), AppendKind::Other, identities(&world));
        drop(send());
        assert!(stand.retained_claims().is_empty());
        assert_eq!(seat.send(at, Vec::new(), AppendKind::Other, identities(&world)).await.unwrap_err(),
            WriteError::Definite(Refusal::Malformed));
        let mut waiting = Box::pin(send());
        assert!(futures::poll!(&mut waiting).is_pending());
        drop(waiting);
        assert!(!stand.unknown_seen());
        assert!(stand.retained_claims().is_empty());
        gate.0.store(false, Ordering::Release);
        let pending = send().await.unwrap();
        let expected = pending.expectation();
        drop(pending);
        assert!(stand.unknown_seen());
        assert_eq!(stand.retained_claims(), vec![RetainedClaim::Uncertain(expected)]);
    }

    #[test]
    fn dropping_an_unsettled_verified_pending_marks_stand_unknown_and_blocks_roll() {
        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(0),
            rtdb_effects::deterministic::FaultPlan::empty(),
        ).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        det.block_on(async move {
            let (world, _, capability) = hot_writer().await;
            let verifier = identities(&world);
            let (_release_tx, release_rx) = tokio::sync::oneshot::channel();
            let script = Arc::new(Mutex::new(std::collections::VecDeque::from([AckRewrite::Hold(release_rx)])));
            let (wrapped, _) = InterceptAck::new(capability, script);
            let capacity = Arc::new(AppendCapacity::new(NonZeroUsize::new(4).unwrap(), Arc::clone(&monotonic)));
            let now = {
                let monotonic = Arc::clone(&monotonic);
                move || monotonic.now().into_std()
            };
            let lease = Arc::clone(&monotonic);
            let seat = Seat::new(Box::new(wrapped), Vec::new(), now)
                .with_append_capacity(Some(Arc::clone(&capacity)))
                .with_lease_clock(lease, Q, || RATE);
            let segment = seat.segment();
            let pending = seat.send(segment.genesis.base, record(), AppendKind::Submits, verifier).await.unwrap();
            let claim = pending.expectation();
            drop(pending);
            assert_eq!(seat.stand().retained_claims(), vec![RetainedClaim::Uncertain(claim)]);
            assert!(seat.stand().unknown_seen());
            assert!(!seat.has_head_lease());
            assert_eq!(capacity.try_totals(), None);
            assert_eq!(seat.roll(segment.id, None).await, Err(WriteError::unknown(UnknownCause::Append).into()));
        });
    }

    #[tokio::test]
    async fn keeper_limits_held_sender_refuses_a_gap_before_claiming() {
        let (world, _, capability) = hot_writer().await;
        let seat = Seat::new(capability, Vec::new(), std::time::Instant::now);
        let stand = seat.stand();
        let first = stand.segment.genesis.base;
        let mut group = [(first, record().remove(0)), (Lsn(first.0 + 2), record().remove(0))];
        let attempt = seat.send_group(SealedGroup::raw(&group), AppendKind::Other, None, identities(&world)).await;
        assert!(matches!(attempt, Err(WriteError::Definite(Refusal::Malformed))));
        assert!(stand.retained_claims().is_empty());
        assert!(!stand.unknown_seen());
        group[1].0 = Lsn(first.0 + 1);
        let pending = seat.send_group(SealedGroup::raw(&group), AppendKind::Other, None, identities(&world)).await.unwrap();
        assert_eq!(pending.await.unwrap().end(), group[1].0);
    }

    #[tokio::test]
    async fn same_database_and_epoch_cannot_replace_the_opening_verifier() {
        let (world, handle, capability) = hot_writer().await;
        let log = database_log(&world, handle, capability.segment().db());
        let mut opening = log.clone();
        opening.set_fixture_verifier(Arc::new(logkeeper_testkit::TestIdentities::new()));
        let writer = Arc::new(Seat::new(capability, Vec::new(), std::time::Instant::now));
        writer.bind_origin(&opening, 1).unwrap();
        let seat = crate::segment_log::SeatedLog {
            log, writer, epoch: rtdb_value::coord::WriterEpoch(1), witnessed: Arc::default(),
        };
        let stand = seat.stand();
        let pending = seat.send_group(SealedGroup::raw(&[(stand.segment.genesis.base, record().remove(0))]), AppendKind::Other, None)
            .await.unwrap();
        let claim = pending.expectation();
        assert!(matches!(pending.await, Err(VerifiedAppendError::InvalidAck(_))));
        assert_eq!(stand.retained_claims(), vec![RetainedClaim::Uncertain(claim)]);
        assert!(stand.unknown_seen());
    }

    #[tokio::test]
    async fn cancellation_during_the_post_verification_fence_keeps_the_sealed_claim() {
        #[derive(Default)]
        struct PauseAfterReply {
            checks: std::sync::atomic::AtomicUsize,
            entered: tokio::sync::Notify,
        }
        impl crate::database_scope::CellWriteFence for PauseAfterReply {
            fn check(&self, _: &CellId) -> BoxFuture<'_, ReadResult<()>> {
                Box::pin(async move {
                    if self.checks.fetch_add(1, Ordering::Relaxed) == 1 {
                        self.entered.notify_one();
                        std::future::pending::<()>().await;
                    }
                    Ok(())
                })
            }
        }

        let (world, handle, capability) = hot_writer().await;
        let log = database_log(&world, handle, capability.segment().db());
        let fence = Arc::new(PauseAfterReply::default());
        let writer = Seat::new(capability, Vec::new(), std::time::Instant::now)
            .with_cell_write_fence(Some(fence.clone()));
        let seat = crate::segment_log::SeatedLog {
            log, writer: Arc::new(writer), epoch: rtdb_value::coord::WriterEpoch(1), witnessed: Arc::default(),
        };
        let old = seat.stand();
        let group = [(old.segment.genesis.base, record().remove(0))];
        let mut pending = Box::pin(seat.send_group(SealedGroup::raw(&group), AppendKind::Other, None).await.unwrap());
        let claim = pending.expectation();
        tokio::select! {
            biased;
            result = &mut pending => panic!("reply passed the suspended fence: {result:?}"),
            () = fence.entered.notified() => {}
        }
        let snapshot = old.retained_claims();
        let [RetainedClaim::Verified(packet)] = snapshot.as_slice() else { panic!("missing verified packet") };
        assert_eq!(claim.refine(packet), Some(*packet));
        assert!(packet.commitment().sealed_chain().is_some());
        drop(pending);
        assert!(old.unknown_seen());
        assert_eq!(old.retained_claims(), snapshot);
        assert!(matches!(seat.send_group(SealedGroup::raw(&group), AppendKind::Other, None).await, Err(WriteError::Unknown(_))));
        assert_eq!(seat.writer.recover_append(&seat.log, old.segment.id, 1).await,
            Ok(Some(Recovered::Resumed { through: seat.writer.settled_end(old.segment.id, claim.last()) })));
        assert!(!old.same_opening(&seat.stand()));
        assert!(seat.stand().retained_claims().is_empty());
        assert_eq!(old.retained_claims(), snapshot);
    }

    #[tokio::test]
    async fn recovery_snapshots_a_buffered_reply_before_the_ordered_owner_drops_it() {
        buffered_reply_after_recovery(false).await;
    }

    #[tokio::test]
    async fn a_delayed_observation_cannot_settle_on_the_resumed_opening() {
        buffered_reply_after_recovery(true).await;
    }

    async fn buffered_reply_after_recovery(deliver: bool) {
        let (world, handle, capability) = hot_writer().await;
        let db = capability.segment().db().clone();
        let scope = logkeeper_contract::Scope { cell: db.cell.clone(), pool: db.pool.clone() };
        let log = {
            let state = world.lock().unwrap();
            crate::PoolLog::over(
                rtdb_effects::system::monotonic(),
                Arc::new(handle), state.segment_keys(), state.identities(), crate::CellLimits::TEST_DEFAULT, scope,
            ).database(uuid::Uuid::from_u128(db.db.0))
        };
        let seat = crate::segment_log::SeatedLog {
            log, writer: Arc::new(Seat::new(capability, Vec::new(), std::time::Instant::now)),
            epoch: rtdb_value::coord::WriterEpoch(1), witnessed: Arc::new(crate::WitnessedTime::new()),
        };
        let old = seat.stand();
        let at = old.segment.genesis.base;
        let send = |p| vec![(p, record().remove(0))];
        let first = seat.send_group(SealedGroup::raw(&send(at)), AppendKind::Other, None).await.unwrap();
        let a = first.expectation();
        let first = first.await.unwrap();
        let second = seat.send_group(SealedGroup::raw(&send(Lsn(at.0 + 1))), AppendKind::Other, None).await.unwrap();
        let b = second.expectation();
        let queued = second.await.unwrap();
        assert!(!old.unknown_seen());
        drop(first);
        let snapshot = old.retained_claims();
        assert_eq!(snapshot.len(), 2);
        for (entry, sent) in snapshot.iter().zip([a, b]) {
            let RetainedClaim::Verified(packet) = entry else { panic!("verified packet required") };
            assert_eq!(sent.refine(packet), Some(*packet));
            assert!(packet.commitment().sealed_chain().is_some());
        }
        assert_eq!(seat.writer.recover_append(&seat.log, old.segment.id, 1).await,
            Ok(Some(Recovered::Resumed { through: seat.writer.settled_end(old.segment.id, b.last()) })));
        assert_eq!(queued.authority(), crate::segment_log::ObservedAuthority::HistoricalOnly);
        let next = Lsn(b.last().0 + 1);
        let fresh = seat.send_group(SealedGroup::raw(&send(next)), AppendKind::Other, None).await.unwrap();
        let c = fresh.expectation();
        let fresh = fresh.await.unwrap();
        let current = seat.stand().retained_claims();
        let [RetainedClaim::Verified(packet)] = current.as_slice() else { panic!("expected successor packet") };
        assert_eq!(c.refine(packet), Some(*packet));
        assert!(packet.commitment().sealed_chain().is_some());
        if deliver {
            let late = queued.observe();
            assert_eq!(late.packet.end(), b.last());
            assert_eq!(late.packet.authority(), crate::segment_log::ObservedAuthority::HistoricalOnly);
            assert!(matches!(seat.require_settlement(&[late.packet]),
                Err(crate::segment_log::SegmentLogError::Unavailable)));
        } else {
            drop(queued);
        }
        assert_eq!(old.retained_claims(), snapshot);
        assert!(!old.same_opening(&seat.stand()));
        assert_eq!(seat.stand().retained_claims(), current);
        let observed = fresh.observe();
        assert_eq!(observed.packet.end(), next);
        seat.require_settlement(&[observed.packet]).unwrap();
        assert!(seat.stand().retained_claims().is_empty());
        assert!(seat.stand().is_current_authority());
    }

    async fn faulted_reads() -> (crate::segment_log::SeatedLog, Arc<logkeeper_testkit::FaultLog<MemoryLog>>) {
        let (world, handle, capability) = hot_writer().await;
        let db = capability.segment().db().clone();
        let faults = Arc::new(logkeeper_testkit::FaultLog::new(handle));
        let log = {
            let state = world.lock().unwrap();
            crate::PoolLog::over(
                rtdb_effects::system::monotonic(), faults.clone(), state.segment_keys(), state.identities(),
                crate::CellLimits::TEST_DEFAULT, logkeeper_contract::Scope { cell: db.cell, pool: db.pool },
            ).database(uuid::Uuid::from_u128(db.db.0))
        };
        let seat = crate::segment_log::SeatedLog {
            log, writer: Arc::new(Seat::new(capability, Vec::new(), std::time::Instant::now)),
            epoch: rtdb_value::coord::WriterEpoch(1), witnessed: Arc::default(),
        };
        (seat, faults)
    }

    #[tokio::test]
    async fn a_refused_read_after_reseal_keeps_the_packet_and_unpublished_successor() {
        let (seat, faults) = faulted_reads().await;
        let old = seat.stand();
        let at = old.segment.genesis.base;
        let queued = seat.send_group(SealedGroup::raw(&[(at, record().remove(0))]), AppendKind::Other, None)
            .await.unwrap().await.unwrap();
        let snapshot = old.retained_claims();
        assert_eq!(snapshot.len(), 1);
        let denied = Refusal::StorageDenied { operation: logkeeper_contract::ObjectOperation::Get, object: "packet".into() };
        faults.inject(logkeeper_testkit::LogCall::Read, denied.clone().into());
        assert_eq!(seat.writer.roll(old.segment.id, None).await, Err(RecoveryError::Settlement(denied)));
        assert_eq!(lock(&seat.writer.unpublished_successors).len(), 1);
        assert!(old.same_opening(&seat.stand()) && old.unknown_seen());
        assert_eq!(queued.observe().packet.authority(), crate::segment_log::ObservedAuthority::HistoricalOnly);
        assert_eq!(old.retained_claims(), snapshot);
        assert!(!seat.writer.holds().await);
    }

    #[tokio::test]
    async fn a_refused_packet_read_preserves_the_claim_and_reports_the_read_failure() {
        for terminal in [
            Refusal::StorageDenied { operation: logkeeper_contract::ObjectOperation::Get, object: "packet".into() },
            Refusal::EndUnrecorded,
        ] {
            let (opened, faults) = faulted_reads().await;
            let seat = opened.writer;
            let log = opened.log;
            let old = seat.stand();
            let from = old.segment.id;
            let at = old.segment.genesis.base;
            let own = record();
            seat.append(at, own.clone(), AppendKind::Other, Arc::clone(&log.verifier)).await.unwrap();
            let claim = AppendExpectation::for_records(from, at, &own, None).unwrap();
            old.mark_unknown_claim(claim);
            for (refusal, withdrawn) in [(Refusal::Busy, false), (terminal, true)] {
                faults.inject(logkeeper_testkit::LogCall::Read, refusal.clone().into());
                assert_eq!(seat.recover_append(&log, from, 1).await, Err(RecoveryError::Settlement(refusal)));
                assert_eq!(seat.is_withdrawn(), withdrawn);
                assert!(old.same_opening(&seat.stand()));
                assert!(old.unknown_seen());
                assert_eq!(old.retained_claims(), vec![RetainedClaim::Uncertain(claim)]);
            }
            assert!(!seat.holds().await);
            assert_eq!(seat.recover_append(&log, from, 1).await, Err(Refusal::Fenced.into()));
        }
    }

    #[tokio::test]
    async fn recover_append_settles_the_retained_claim_by_its_packet_not_its_position() {
        let (world, handle, capability) = hot_writer().await;
        let verifier = identities(&world);
        let db = capability.segment().db().clone();
        let scope = logkeeper_contract::Scope { cell: db.cell.clone(), pool: db.pool.clone() };
        let log = {
            let state = world.lock().unwrap();
            crate::PoolLog::over(
                rtdb_effects::system::monotonic(),
                Arc::new(handle), state.segment_keys(), state.identities(), crate::CellLimits::TEST_DEFAULT, scope,
            )
            .database(uuid::Uuid::from_u128(db.db.0))
        };
        let seat = Seat::new(capability, Vec::new(), std::time::Instant::now);

        let s1 = seat.segment();
        let own = record();
        seat.append(s1.genesis.base, own.clone(), AppendKind::Other, Arc::clone(&verifier)).await.unwrap();
        let claim = AppendExpectation::for_records(s1.id, s1.genesis.base, &own, None).unwrap();
        seat.stand().mark_unknown_claim(claim);
        assert_eq!(seat.stand().retained_claims(), vec![RetainedClaim::Uncertain(claim)]);
        assert_eq!(seat.roll(s1.id, None).await, Err(WriteError::unknown(UnknownCause::Append).into()));
        let unknown = seat.stand();
        // A quorum holds the writer's frontier on the live head: it resumes there without a fence, on a new opening.
        assert_eq!(seat.recover_append(&log, s1.id, 1).await, Ok(Some(Recovered::Resumed { through: seat.settled_end(s1.id, claim.last()) })));
        assert!(!seat.is_withdrawn());
        assert_eq!(seat.segment().id, s1.id);
        assert!(seat.stand().is_current_authority());
        assert!(!seat.stand().same_opening(&unknown));
        assert!(seat.stand().retained_claims().is_empty());
        assert!(!seat.has_head_lease(), "a resumption grants no head lease");

        let next = Lsn(claim.last().0 + 1);
        seat.append(next, record(), AppendKind::Other, Arc::clone(&verifier)).await.unwrap();
        let other = vec![Record::plain(bytes::Bytes::from_static(b"y"), [9; 32])];
        let forged = AppendExpectation::for_records(s1.id, next, &other, None).unwrap();
        seat.stand().mark_unknown_claim(claim);
        seat.stand().mark_unknown_claim(forged);
        // The live round reaches the claim's position, but another packet sits there.
        assert_eq!(seat.recover_append(&log, s1.id, 1).await, Err(Refusal::Corrupted.into()));
        assert!(seat.is_withdrawn());
        assert!(seat.stand().fence_seen());
    }

    /// A capability whose live settlement answers as scripted: `Undecided` over a real round of its segment, or a
    /// replay of the first real `Resumed`, which the seat must check against its own authority.
    struct ScriptedSettlement {
        inner: Box<dyn Writer>,
        replay: Option<Mutex<Option<logkeeper_contract::HeldRound>>>,
    }

    impl Writer for ScriptedSettlement {
        fn segment(&self) -> &SegmentRef { self.inner.segment() }
        fn installed_head(&self) -> &Versioned<Head> { self.inner.installed_head() }
        fn stamps(&self) -> BoxFuture<'_, ReadResult<logkeeper_contract::Stamps>> { self.inner.stamps() }
        fn settle_live(&self) -> BoxFuture<'_, WriteResult<LiveSettlement>> {
            Box::pin(async move {
                let Some(replay) = &self.replay else {
                    return Ok(LiveSettlement::Undecided { round: self.inner.stamps().await? });
                };
                let first = lock(replay).clone();
                if let Some(held) = first {
                    return Ok(LiveSettlement::Resumed { held });
                }
                let settled = self.inner.settle_live().await?;
                if let LiveSettlement::Resumed { held } = &settled {
                    *lock(replay) = Some(held.clone());
                }
                Ok(settled)
            })
        }
        fn append_with_ceiling(&self, at: Lsn, records: Vec<Record>, max_wall_us: Option<i64>, start: LeaseStart) -> WriteResult<Pending> {
            self.inner.append_with_ceiling(at, records, max_wall_us, start)
        }
        fn ready(&self) -> BoxFuture<'_, ()> { self.inner.ready() }
        fn checkpoint(&self, through: Lsn, root: Digest32, last_masking: Lsn) -> ReadResult<Checkpoint> {
            self.inner.checkpoint(through, root, last_masking)
        }
        fn committed_seal(&self, through: Lsn) -> ReadResult<BatchSeal> { self.inner.committed_seal(through) }
        fn committed_seal_holding(&self, at: Lsn) -> ReadResult<BatchSeal> { self.inner.committed_seal_holding(at) }
        fn crowded(&self) -> bool { self.inner.crowded() }
        fn needs_reseal(&self) -> bool { self.inner.needs_reseal() }
        fn reseal(self: Box<Self>, checkpoint: Option<Checkpoint>) -> BoxFuture<'static, Result<Box<dyn Writer>, ResealFailed>> {
            self.inner.reseal(checkpoint)
        }
    }

    fn database_log(world: &Arc<std::sync::Mutex<MemoryLogWorld>>, handle: MemoryLog, db: &logkeeper_contract::DbRef) -> DatabaseLog {
        let scope = logkeeper_contract::Scope { cell: db.cell.clone(), pool: db.pool.clone() };
        let state = world.lock().unwrap();
        crate::PoolLog::over(rtdb_effects::system::monotonic(), Arc::new(handle), state.segment_keys(), state.identities(), crate::CellLimits::TEST_DEFAULT, scope)
            .database(uuid::Uuid::from_u128(db.db.0))
    }

    #[tokio::test(start_paused = true)]
    async fn an_undecided_settlement_fences_only_once_keeper_time_passes_its_wait() {
        let (world, handle, capability) = hot_writer().await;
        let verifier = identities(&world);
        let log = database_log(&world, handle, &capability.segment().db().clone());
        let seat = Seat::new(Box::new(ScriptedSettlement { inner: capability, replay: None }), Vec::new(), std::time::Instant::now);
        let s1 = seat.segment();
        let first = seat.append(s1.genesis.base, record(), AppendKind::Other, verifier).await.unwrap().end();
        world.lock().unwrap().set_time(1_800_000_000_000_000);
        let admitted = AppendExpectation::for_records(s1.id, first, &record(), None).unwrap();
        let undecided = AppendExpectation::for_records(s1.id, Lsn(first.0 + 1), &record(), None).unwrap();
        seat.stand().mark_unknown_claim(undecided);
        seat.stand().mark_unknown_claim(admitted);

        assert_eq!(seat.recover_append(&log, s1.id, 1).await, Err(Refusal::Unreachable.into()));
        let stand = seat.stand();
        assert_eq!(stand.segment.id, s1.id, "keeper time stands still, so nothing is fenced");
        assert!(stand.unknown_seen() && !stand.fence_seen() && !seat.is_withdrawn());
        assert!(!stand.is_current_authority(), "nothing settles on the stand while it waits");
        let deadline = lock(&stand.undecided).expect("the first undecided round sets the wait");
        assert_eq!(seat.recover_append(&log, s1.id, 1).await, Err(Refusal::Unreachable.into()));
        assert_eq!(*lock(&seat.stand().undecided), Some(deadline), "a retry continues the same wait");

        world.lock().unwrap().set_time(deadline.as_micros().saturating_add(600_000_000));
        assert_eq!(seat.recover_append(&log, s1.id, 1).await, Ok(Some(Recovered::Rolled { end: seat.settled_end(s1.id, first) })));
        assert_ne!(seat.segment().id, s1.id);
        assert!(!seat.is_withdrawn());
    }

    #[tokio::test]
    async fn a_displaced_seat_never_resumes_on_a_live_settlement() {
        let (world, handle, capability) = hot_writer().await;
        let verifier = identities(&world);
        let db = capability.segment().db().clone();
        let log = database_log(&world, handle, &db);
        let old = capability.segment().clone();
        let seat = Seat::new(
            Box::new(ScriptedSettlement { inner: capability, replay: Some(Mutex::default()) }), Vec::new(), std::time::Instant::now,
        );
        seat.append(old.genesis.base, record(), AppendKind::Other, verifier).await.unwrap();
        let Ok(LiveSettlement::Resumed { held }) = seat.held.write().await.as_ref().unwrap().settle_live().await else {
            panic!("a quorum holds the append before the seat is displaced");
        };
        assert_eq!((held.segment(), held.last()), (old.id, old.genesis.base));
        let fencer = MemoryLog::handle(&world, [2; 32], NodeId(2), db.cell.clone(), db.pool.clone(), Arc::new(NoRoots));
        world.lock().unwrap().silence([1; 32]);
        let head = logkeeper_contract::HeadReads::head(&fencer, &db).await.unwrap().expect("a head");
        let Sealed::Hot { .. } = fencer.seal(logkeeper_contract::SealEnvelope::new(&db, head.version, Next::Hot { checkpoint: None, last_allowed: None })).await.unwrap()
        else { panic!("the fencer takes the head") };
        seat.stand().mark_unknown();

        assert!(matches!(seat.recover_append(&log, old.id, 1).await, Err(RecoveryError::Write(WriteError::Definite(Refusal::HeadMoved { .. })))));
        assert!(seat.stand().fence_seen(), "the seat marks itself displaced, not resumed");
        assert!(seat.stand().unknown_seen());
    }

    #[tokio::test]
    async fn a_live_settlement_never_resumes_past_the_cells_writer_fence() {
        struct Fenced;

        impl crate::database_scope::CellWriteFence for Fenced {
            fn check(&self, _: &logkeeper_contract::CellId) -> logkeeper_contract::BoxFuture<'_, ReadResult<()>> {
                Box::pin(async { Err(Refusal::Fenced) })
            }
        }

        let (world, handle, capability) = hot_writer().await;
        let log = database_log(&world, handle, &capability.segment().db().clone());
        let old = capability.segment().clone();
        let seat = Seat::new(capability, Vec::new(), std::time::Instant::now).with_cell_write_fence(Some(Arc::new(Fenced)));
        seat.stand().mark_unknown();

        assert_eq!(seat.recover_append(&log, old.id, 1).await, Err(Refusal::Fenced.into()));
        assert!(seat.stand().fence_seen());
        assert_eq!(seat.segment().id, old.id);
    }

    #[tokio::test]
    async fn ordinary_roll_rejects_an_interior_chain_substitution_below_the_same_tip() {
        let (world, handle, capability) = hot_writer().await;
        let log = database_log(&world, handle, capability.segment().db());
        let seat = crate::segment_log::SeatedLog {
            log, writer: Arc::new(Seat::new(capability, Vec::new(), std::time::Instant::now)),
            epoch: rtdb_value::coord::WriterEpoch(1), witnessed: Arc::default(),
        };
        let stand = seat.stand();
        let mut queued = Vec::new();
        for offset in 0..3 {
            let at = Lsn(stand.segment.genesis.base.0 + offset);
            queued.push(seat.send_group(SealedGroup::raw(&[(at, record().remove(0))]), AppendKind::Other, None)
                .await.unwrap().await.unwrap());
        }
        let middle = stand.retained_claims()[1].expectation();
        let (previous, mut chain) = middle.commitment().sealed_chain().unwrap();
        chain[0] ^= 1;
        let wrong = AppendExpectation::sealed(middle.segment(), middle.at(), middle.last(),
            middle.plain_root(), previous, chain, middle.max_wall_us()).unwrap();
        lock(&stand.retained_claims)[1] = RetainedClaim::Verified(wrong);
        assert_eq!(seat.writer.roll(stand.segment.id, None).await, Err(Refusal::Corrupted.into()));
        assert!(seat.writer.is_withdrawn());
        assert!(queued.iter().all(|reply| reply.authority() == crate::segment_log::ObservedAuthority::HistoricalOnly));
    }

    struct PauseRoll {
        origin: SegmentId,
        entered: Arc<tokio::sync::Notify>,
        allow: AtomicBool,
    }

    impl SegmentRegistrar for PauseRoll {
        fn binding(&self) -> u128 { 7 }

        fn register(&self, opening: SegmentOpening) -> futures::future::BoxFuture<'static, rtdb_value::error::Result<()>> {
            if opening.segment == self.origin || self.allow.load(Ordering::Acquire) {
                return Box::pin(std::future::ready(Ok(())));
            }
            self.entered.notify_one();
            Box::pin(std::future::pending())
        }
    }

    #[test]
    fn two_cancelled_registrations_keep_the_first_installed_cut() {
        run_scoped_test(async |effects| {
            use crate::segment_log::commitment::StoredFrame;
            use rtdb_history::frame_header::{ContinuingHeader, ContinuingTime, FrameCoordinates, FrameHeader, FrameOpening};
            use rtdb_value::timestamp::Timestamp;

            let open = scoped_test_logs(effects);
            let (log, _) = open(1);
            let created = log.create(bytes::Bytes::new()).await.unwrap();
            let Sealed::Hot { head, writer } = log.seal(
                created.version, Next::Hot { checkpoint: None, last_allowed: None },
            ).await.unwrap() else { panic!("expected the original writer") };
            let clock = effects.monotonic().clone();
            let seat = Seat::new(writer, Vec::new(), move || clock.now().into_std()).with_segment_registration();
            let origin = seat.segment();
            let epoch = head.version.0;
            seat.bind_origin(&log, epoch).unwrap();
            let gate = Arc::new(PauseRoll {
                origin: origin.id, entered: Arc::default(), allow: AtomicBool::new(false),
            });
            seat.register_segment(gate.clone()).await.unwrap();
            let header = FrameHeader::Continuing(ContinuingHeader {
                segment: origin.id, idle_rounds: Vec::new(), time: ContinuingTime::Committed(Timestamp(29)),
                coordinates: FrameCoordinates::aligned(0), digest: [3; 32], commitment: None,
            });
            let opening = FrameOpening { header, record_leaf: [7; 32] };
            let commitment = opening.commitment().unwrap();
            let stored = StoredFrame { opening, ciphertext: b"record" }.encode().unwrap();
            let mut pending = seat.send(origin.genesis.base, vec![Record::plain(stored, commitment)],
                AppendKind::Other, Arc::clone(&log.verifier)).await.unwrap();
            let reply = std::future::poll_fn(|cx| pending.poll_unobserved(cx)).await.unwrap();
            let claim = reply.packet().expectation();
            drop(reply);
            drop(pending);
            tokio::select! {
                biased;
                result = seat.roll(origin.id, None) => panic!("roll passed registration: {result:?}"),
                () = gate.entered.notified() => {}
            }
            let first = lock(&seat.unpublished_successors)[0].clone();
            let end = first.genesis.predecessor_end();
            assert_eq!(end, claim.last());
            assert_eq!(seat.segment(), origin);
            assert!(seat.stand().unknown_seen());
            effects.monotonic().sleep(TAKEOVER_QUIET * 2).await;
            tokio::select! {
                biased;
                result = seat.recover_append(&log, origin.id, epoch) => panic!("recovery passed registration: {result:?}"),
                () = gate.entered.notified() => {}
            }
            let path = lock(&seat.unpublished_successors).clone();
            assert_eq!(path.len(), 2);
            assert_eq!(path[0], first);
            assert_eq!(seat.stand().retained_claims(), vec![RetainedClaim::Verified(claim)]);
            assert_eq!(seat.segment(), origin);
            effects.monotonic().sleep(TAKEOVER_QUIET * 2).await;
            gate.allow.store(true, Ordering::Release);
            assert_eq!(seat.recover_append(&log, origin.id, epoch).await, Ok(Some(Recovered::Rolled { end: seat.settled_end(origin.id, end) })));
            assert_eq!(seat.stand().tail, vec![origin, first, path[1].clone()]);
            assert!(lock(&seat.unpublished_successors).is_empty());
        });
    }

    #[tokio::test]
    async fn cancelled_roll_restores_custody_even_after_a_concurrent_observation() {
        let (world, handle, capability) = hot_writer().await;
        let log = database_log(&world, handle, capability.segment().db());
        let seat = crate::segment_log::SeatedLog {
            log, writer: Arc::new(Seat::new(capability, Vec::new(), std::time::Instant::now).with_segment_registration()),
            epoch: rtdb_value::coord::WriterEpoch(7), witnessed: Arc::default(),
        };
        let stand = seat.stand();
        let entered = Arc::new(tokio::sync::Notify::new());
        seat.writer.register_segment(Arc::new(PauseRoll {
            origin: stand.segment.id, entered: Arc::clone(&entered), allow: AtomicBool::new(false),
        })).await.unwrap();
        let reply = seat.send_group(SealedGroup::raw(&[(stand.segment.genesis.base, record().remove(0))]), AppendKind::Other, None)
            .await.unwrap().await.unwrap();
        let snapshot = stand.retained_claims();
        let mut rolling = Box::pin(seat.writer.roll(stand.segment.id, None));
        tokio::select! {
            biased;
            result = &mut rolling => panic!("roll passed pending registration: {result:?}"),
            () = entered.notified() => {}
        }
        let observed = reply.observe();
        assert!(stand.retained_claims().is_empty());
        drop(rolling);
        assert!(!seat.writer.holds().await);
        assert!(stand.unknown_seen());
        assert_eq!(stand.retained_claims(), snapshot);
        let path = lock(&seat.writer.unpublished_successors).clone();
        assert_eq!(path.len(), 1);
        assert_eq!(path[0].genesis.predecessor_end(), snapshot[0].expectation().last());
        assert!(seat.require_settlement(&[observed.packet]).is_err());
    }

    #[tokio::test]
    async fn cancelled_roll_upgrades_a_reclaimed_packet_without_charging_it_twice() {
        let (world, _handle, capability) = hot_writer().await;
        let seat = Seat::new(capability, Vec::new(), std::time::Instant::now);
        let stand = seat.stand();
        let at = stand.segment.genesis.base;
        let mut pending = seat.send(at, record(), AppendKind::Other, identities(&world)).await.unwrap();
        let reply = std::future::poll_fn(|cx| pending.poll_unobserved(cx)).await.unwrap();
        let claim = reply.packet().expectation();
        let other = AppendExpectation::for_records(stand.segment.id, at, &record(), Some(7)).unwrap();
        let snapshot = stand.retained_claims();
        let guard = RollGuard(Some((&stand, &snapshot)));
        stand.observed_reply(claim);
        assert!(stand.retained_claims().is_empty());
        stand.mark_unknown_claim(claim);
        stand.mark_unknown_claim(other);
        drop(guard);
        stand.observed_reply(claim);
        stand.mark_unknown_claim(claim);
        assert_eq!(stand.retained_claims(), vec![RetainedClaim::Verified(claim), RetainedClaim::Uncertain(other)]);
    }

    #[tokio::test]
    async fn retained_claims_keep_each_distinct_packet_of_the_origin() {
        let (_world, _handle, capability) = hot_writer().await;
        let seat = Seat::new(capability, Vec::new(), std::time::Instant::now);
        let stand = seat.stand();
        let own = stand.segment.id;
        let later = AppendExpectation::for_records(own, Lsn(5), &record(), None).unwrap();
        let earlier = AppendExpectation::for_records(own, Lsn(3), &record(), None).unwrap();
        let foreign = AppendExpectation::for_records(SegmentId(own.0.wrapping_add(1)), Lsn(1), &record(), None).unwrap();
        stand.mark_unknown_claim(later);
        stand.mark_unknown_claim(earlier);
        stand.mark_unknown_claim(later);
        stand.mark_unknown_claim(foreign);
        assert!(stand.unknown_seen());
        assert_eq!(stand.retained_claims(), vec![RetainedClaim::Uncertain(later), RetainedClaim::Uncertain(earlier)]);
    }

    #[tokio::test]
    async fn recovery_cannot_use_or_reinstall_a_successor_forgotten_during_the_authority_read() {
        #[derive(Default)]
        struct Pause {
            armed: AtomicBool,
            entered: tokio::sync::Notify,
            release: tokio::sync::Notify,
        }
        impl crate::database_scope::CellWriteFence for Pause {
            fn check(&self, _: &CellId) -> BoxFuture<'_, ReadResult<()>> {
                Box::pin(async move {
                    if self.armed.swap(false, Ordering::AcqRel) {
                        self.entered.notify_one();
                        self.release.notified().await;
                    }
                    Ok(())
                })
            }
        }

        let (world, handle, capability) = hot_writer().await;
        let log = database_log(&world, handle, capability.segment().db());
        let fence = Arc::new(Pause::default());
        let seat = Seat::new(capability, Vec::new(), std::time::Instant::now)
            .with_cell_write_fence(Some(fence.clone()));
        let mut segments = Vec::new();
        for _ in 0..3 {
            let segment = seat.segment();
            seat.append(segment.genesis.base, record(), AppendKind::Other, identities(&world)).await.unwrap();
            seat.roll(segment.id, None).await.unwrap();
            segments.push(segment.id);
        }
        let current = seat.segment();
        seat.append(current.genesis.base, record(), AppendKind::Other, identities(&world)).await.unwrap();
        for (from, dropped) in [(segments[0], &segments[..2]), (current.id, &segments[2..])] {
            if from == current.id { seat.stand().mark_unknown(); }
            fence.armed.store(true, Ordering::Release);
            let mut recovery = Box::pin(seat.recover_append(&log, from, 1));
            tokio::select! {
                biased;
                result = &mut recovery => panic!("recovery passed the suspended fence: {result:?}"),
                () = fence.entered.notified() => {}
            }
            if from == current.id {
                drop(recovery);
                assert!(seat.stand().unknown_seen());
                assert_eq!(seat.roll(from, None).await, Err(WriteError::unknown(UnknownCause::Append).into()));
                fence.armed.store(true, Ordering::Release);
                recovery = Box::pin(seat.recover_append(&log, from, 1));
                tokio::select! {
                    biased;
                    result = &mut recovery => panic!("retry passed the suspended fence: {result:?}"),
                    () = fence.entered.notified() => {}
                }
            }
            seat.forget(dropped);
            fence.release.notify_one();
            if from == current.id {
                assert_eq!(recovery.await, Ok(Some(Recovered::Resumed { through: seat.settled_end(current.id, current.genesis.base) })));
            } else {
                assert_eq!(recovery.await, Err(WriteError::unknown(UnknownCause::Append).into()));
            }
        }
        assert!(seat.stand().tail.is_empty());
        assert_eq!(seat.roll(segments[1], None).await, Err(WriteError::unknown(UnknownCause::Append).into()));
    }

    #[tokio::test]
    async fn consecutive_packets_cross_only_the_complete_owned_path_of_empty_rolls() {
        let (world, _log, writer) = hot_writer().await;
        let verifier = identities(&world);
        let seat = Seat::new(writer, Vec::new(), std::time::Instant::now);
        let first = seat.segment();
        let before = seat.append(first.genesis.base, record(), AppendKind::Other, Arc::clone(&verifier)).await.unwrap();
        for _ in 0..3 {
            assert_eq!(seat.roll(seat.segment().id, None).await.unwrap(), before.end());
        }
        let stand = seat.stand();
        let after = seat.append(stand.segment.genesis.base, record(), AppendKind::Other, verifier).await.unwrap();
        let between = stand.intervening(first.id).unwrap();
        assert_eq!(between.len(), 2);
        let follows = |path: &[SegmentRef]| after.packet().follows(before.packet(), path, &stand.segment);
        assert!(follows(between));
        assert!(!follows(&[]));
        assert!(!follows(&between[1..]));
        assert!(!follows(&[between[1].clone(), between[0].clone()]));
        seat.forget(&[first.id, between[0].id]);
        assert!(seat.stand().intervening(first.id).is_none());
        assert!(follows(between));
    }

    #[tokio::test]
    async fn rolled_end_derives_authentic_predecessor_end_and_refuses_evicted_or_unrelated_segments() {
        let (world, handle, capability) = hot_writer().await;
        let verifier = identities(&world);
        let db = capability.segment().db().clone();
        let scope = logkeeper_contract::Scope { cell: db.cell.clone(), pool: db.pool.clone() };
        let log = {
            let state = world.lock().unwrap();
            crate::PoolLog::over(
                rtdb_effects::system::monotonic(),
                Arc::new(handle), state.segment_keys(), state.identities(), crate::CellLimits::TEST_DEFAULT, scope,
            )
            .database(uuid::Uuid::from_u128(db.db.0))
        };
        let seat = Seat::new(capability, Vec::new(), std::time::Instant::now);
        let s1 = seat.segment();
        assert_eq!(seat.stand().rolled_end(s1.id), None);

        seat.append(s1.genesis.base, record(), AppendKind::Other, Arc::clone(&verifier)).await.unwrap();
        let end1 = seat.roll(s1.id, None).await.unwrap();
        let s2 = seat.segment();
        assert_eq!(end1, s1.genesis.base);
        assert_eq!(seat.stand().rolled_end(s1.id), Some(end1));
        assert!(seat.stand().intervening(s1.id).unwrap().is_empty());

        seat.append(s2.genesis.base, record(), AppendKind::Other, Arc::clone(&verifier)).await.unwrap();
        let end2 = seat.roll(s2.id, None).await.unwrap();
        let s3 = seat.segment();
        assert_eq!(end2, s2.genesis.base);
        assert_eq!(seat.stand().rolled_end(s3.id), None);
        assert_eq!(seat.stand().rolled_end(s1.id), Some(end1));
        assert_eq!(seat.stand().rolled_end(s2.id), Some(end2));
        assert_eq!(seat.stand().intervening(s1.id).unwrap().iter().map(|s| s.id).collect::<Vec<_>>(), [s2.id]);
        let mut foreign_step = (*seat.stand()).clone();
        foreign_step.own_segments.remove(&s2.id);
        assert!(foreign_step.intervening(s1.id).is_none());

        // Dropping S1 alone preserves S2 in `tail`, whose `Predecessor::Segment` still certifies S1's end.
        seat.forget(&[s1.id]);
        assert_eq!(seat.stand().rolled_end(s1.id), Some(end1));
        assert_eq!(seat.stand().intervening(s1.id).unwrap()[0].id, s2.id);
        assert_eq!(seat.roll(s1.id, None).await, Ok(end1));
        assert_eq!(seat.recover_append(&log, s1.id, 1).await, Ok(Some(Recovered::Rolled { end: seat.settled_end(s1.id, end1) })));

        // Dropping S2 as well removes the only segment certifying S1's predecessor end: never fabricate S3's predecessor end.
        seat.forget(&[s2.id]);
        assert_eq!(seat.stand().rolled_end(s1.id), None);
        assert!(seat.stand().intervening(s1.id).is_none());
        assert_eq!(seat.stand().rolled_end(s2.id), Some(end2));
        assert_eq!(seat.roll(s1.id, None).await, Err(WriteError::unknown(UnknownCause::Append).into()));
        assert_eq!(seat.recover_append(&log, s1.id, 1).await, Err(WriteError::unknown(UnknownCause::Append).into()));

        // An unrelated segment is refused Fenced rather than attributed S3's predecessor end.
        let foreign = SegmentId(999_999);
        assert_eq!(seat.stand().rolled_end(foreign), None);
        assert_eq!(seat.roll(foreign, None).await, Err(Refusal::Fenced.into()));
        assert_eq!(seat.recover_append(&log, foreign, 1).await, Err(Refusal::Fenced.into()));

        // Once fenced, even an already-rolled segment refuses Fenced before returning `rolled_end`.
        seat.stand().mark_fenced();
        assert_eq!(seat.roll(s2.id, None).await, Err(Refusal::Fenced.into()));
        assert_eq!(seat.recover_append(&log, s2.id, 1).await, Err(Refusal::Fenced.into()));
    }

    #[tokio::test]
    async fn a_served_claim_names_the_segment_its_position_was_observed_on() {
        use crate::segment_log::SeatedLog;

        let (world, handle, capability) = hot_writer().await;
        let verifier = identities(&world);
        let db = capability.segment().db().clone();
        let scope = logkeeper_contract::Scope { cell: db.cell.clone(), pool: db.pool.clone() };
        let database = uuid::Uuid::from_u128(db.db.0);
        let log = {
            let state = world.lock().unwrap();
            crate::PoolLog::over(
                rtdb_effects::system::monotonic(),
                Arc::new(handle), state.segment_keys(), state.identities(), crate::CellLimits::TEST_DEFAULT, scope,
            )
            .database(database)
        };
        let seat = Arc::new(Seat::new(capability, Vec::new(), std::time::Instant::now));
        let seated = SeatedLog {
            log: log.clone(), writer: Arc::clone(&seat), epoch: rtdb_value::coord::WriterEpoch(1),
            witnessed: Arc::new(crate::WitnessedTime::new()),
        };
        let s1 = seat.segment();
        seat.append(s1.genesis.base, record(), AppendKind::Other, Arc::clone(&verifier)).await.unwrap();
        let read_on_s1 = seated.observe();
        let end1 = seat.roll(s1.id, None).await.unwrap();
        let s2 = seat.segment();
        seat.append(s2.genesis.base, record(), AppendKind::Other, Arc::clone(&verifier)).await.unwrap();

        read_on_s1.serve(end1).await.unwrap();
        assert_eq!(log.claims().own().unwrap().open_databases(), vec![database]);
        assert_eq!(log.claims().own().unwrap().open_count(), 1);

        let refused = read_on_s1.serve(s2.genesis.base).await.unwrap_err();
        assert_eq!(refused.code.name, crate::errors::LOG_UNAVAILABLE.name);
        assert_eq!(log.claims().own().unwrap().open_count(), 1, "an ambiguous position raises no claim on either segment");

        seated.observe().serve(s2.genesis.base).await.unwrap();
        assert_eq!(log.claims().own().unwrap().open_count(), 2);
    }

    #[test]
    fn late_verified_reply_after_fence_or_withdraw_never_extends_head_lease() {
        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(0),
            rtdb_effects::deterministic::FaultPlan::empty(),
        ).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        det.block_on(async move {
            let (world, _, capability) = hot_writer().await;
            let verifier = identities(&world);
            let (release_tx, release_rx) = tokio::sync::oneshot::channel();
            let script = Arc::new(Mutex::new(std::collections::VecDeque::from([AckRewrite::Hold(release_rx)])));
            let (wrapped, _) = InterceptAck::new(capability, script);
            let now = {
                let monotonic = Arc::clone(&monotonic);
                move || monotonic.now().into_std()
            };
            let lease = Arc::clone(&monotonic);
            let seat = Seat::new(Box::new(wrapped), Vec::new(), now)
                .with_lease_clock(lease, Q, || RATE);
            let stand = seat.stand();
            let pending = seat.send(stand.segment.genesis.base, record(), AppendKind::Submits, verifier).await.unwrap();
            assert!(!seat.has_head_lease());

            // Mark the sending stand fenced while the reply is in flight, then release the genuine verified reply.
            stand.mark_fenced();
            release_tx.send(()).unwrap();
            let verified = pending.await.expect("genuine reply still verifies its own committed prefix");
            assert_eq!(verified.end(), stand.segment.genesis.base);
            assert!(lock(&stand.head_lease).is_none(), "fenced stand must not record a head lease");
            assert!(!seat.has_head_lease());
        });
    }
}
