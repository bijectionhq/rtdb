//! Keeper-witnessed decision time (`Witnessed`), persisted deadlines (`WitnessedDeadline`, `Due`; verdicts are Logkeeper's `DeadlineVerdict`),
//! and the sole producer (`KeeperTime`), built infallibly from a [`DatabaseLog`].

#[allow(clippy::indexing_slicing, reason = "The challenge scan proves its index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod time_step;

use std::{
    sync::{Arc, Weak},
    time::Duration,
};

#[cfg(feature = "test-fixtures")]
use std::sync::atomic::Ordering;

use logkeeper_contract::{
    BoundedInterval, ClockBounds, DeadlineVerdict, EvidenceOrigin, MAX_CLOCK_RATE_PPM, OnlineBounds, RealTimeBounds, SafeLowerBound, SegmentRef, Stamps,
    VerifiedClockRound,
};
use rtdb_value::{
    error::{Anomaly, Result},
    lapse::{WitnessedLower, WitnessedUpper},
    timestamp::Timestamp,
};
use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex, MutexGuard, OnceCell};

use crate::seat::Stand;
use crate::signed_time::witness_step;

use logkeeper_contract::effects::RoundTimer;

/// A keeper-witnessed `[lower, upper]` true-time interval in microseconds since
/// the Unix epoch, already widened ONCE by explicit X-7 [`ClockBounds`]:
/// - `lower` (`earliest_end_us = a[n - 1 - f] - max_ahead_us`) is a sound true-time
///   lower bound on the round's end (`lower <= t_end`);
/// - `upper` (`latest_begin_us = a[f] + max_behind_us`) is a sound true-time
///   upper bound on the round's start (`t_begin <= upper`).
///
/// Carries its [`EvidenceOrigin`] (`Online` measured vs `Offline`). Its
/// constructor is private to `rtdb-log` and reachable only by verifying a
/// keeper answer under X-7 cluster consistency. No host wall clock, monotonic
/// tick, or raw `Timestamp` converts into it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Witnessed {
    lower: Timestamp,
    upper: Timestamp,
    policy_floor: ClockBounds,
    bounds: ClockBounds,
    origin: EvidenceOrigin,
}

impl Witnessed {
    #[cfg(test)]
    pub(crate) fn from_verified_with_bounds(
        lower: Timestamp,
        upper: Timestamp,
        bounds: ClockBounds,
    ) -> Result<Self> {
        Self::from_verified_with_policy_and_origin(lower, upper, bounds, bounds, EvidenceOrigin::Offline)
    }

    pub(crate) fn from_verified_with_policy_and_origin(
        lower: Timestamp,
        upper: Timestamp,
        policy_floor: ClockBounds,
        effective_bounds: ClockBounds,
        origin: EvidenceOrigin,
    ) -> Result<Self> {
        if !time_step::interval_ordered(lower.0, upper.0)
            || !time_step::policy_admitted(policy_floor.is_valid(), effective_bounds.covers(policy_floor))
        {
            return Err(unwitnessed("the witnessed lower bound exceeds its upper bound or has invalid policy/effective bounds"));
        }
        Ok(Self { lower, upper, policy_floor, bounds: effective_bounds, origin })
    }

    pub const fn lower(self) -> Timestamp {
        self.lower
    }

    pub const fn upper(self) -> Timestamp {
        self.upper
    }

    /// Whether `at` lies further ahead of this answer than a commit time may be when it is taken ([`crate::wall_gap::TIME_LIMIT_US`]).
    /// A commit with such a time was signed under wrong clocks.
    pub fn is_far_behind(self, at: Timestamp) -> bool {
        time_step::past_limit(at.0, self.upper.0, crate::wall_gap::TIME_LIMIT_US)
    }

    /// Already-widened Tier 2 [`SafeLowerBound`] (`<= t_end`).
    #[allow(clippy::expect_used, reason = "The only constructor refuses bounds that do not cover the policy, and only valid bounds cover one.")]
    pub const fn lower_bound(self) -> SafeLowerBound {
        SafeLowerBound::from_widened(self.lower.0, self.bounds)
            .expect("Witnessed validates ClockBounds at construction")
    }

    /// Already-widened RTDB [`WitnessedLower`] (`<= t_end`).
    pub const fn witnessed_lower(self) -> WitnessedLower {
        WitnessedLower::from_safe_lower(self.lower_bound())
    }

    /// The upper end as the side a holder may still act on (`t_begin <=` it).
    pub const fn witnessed_upper(self) -> WitnessedUpper {
        WitnessedUpper::from_widened(self.upper)
    }

    /// The exact caller minimum per-answer X-7 policy floor enforced on every keeper answer in this round.
    /// Kept distinct from [`Self::effective_bounds`] so mixed-fleet observations cannot falsely widen policy coverage.
    pub const fn policy_floor(self) -> ClockBounds {
        self.policy_floor
    }

    /// The fleet/provenance X-7 envelope (`signed_bounds ∪ policy_floor`) applied to this round.
    pub const fn effective_bounds(self) -> ClockBounds {
        self.bounds
    }

    /// The explicit X-7 clock bounds already applied to [`Self::lower`] and [`Self::upper`].
    pub const fn clock_bounds(self) -> ClockBounds {
        self.bounds
    }

    /// True-time wait covering a cached key ([`KEY_COPY_HOLD`]) on the slowest allowed boot clock. The reader times that lease on
    /// its own clock under its own policy, which this round does not state, so the wait takes the largest rate any
    /// [`ClockBounds`] admits and not this round's.
    pub fn key_lease_wait(self) -> Duration {
        rtdb_value::lapse::rate_inflated(KEY_COPY_HOLD, MAX_CLOCK_RATE_PPM)
    }

    /// Whether this interval came from a live measured online round or offline verification.
    pub const fn origin(self) -> EvidenceOrigin {
        self.origin
    }

    pub const fn is_online(self) -> bool {
        matches!(self.origin, EvidenceOrigin::Online { .. })
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod deadline;
pub use deadline::WitnessedDeadline;

/// How long after its retirement a leased key, a segment key or a keyring, can still be in the memory of a process that
/// keeps running: its lease, and then the longest sleep of the timer that clears it. Logkeeper's timers and the lease
/// cache of `rtdb_keys` all sleep for at most `KEY_WATCH`, so the waits and the timers share both constants.
///
/// No use needs the second term: each reads a clock that counts a host suspend and refuses once `L_KEY` passed. A
/// suspended host keeps the bytes for as long as it sleeps, which no wait covers, and uses none of them when it wakes.
/// Lean `Erase.SegmentKeyCopies.{a_copy_ends_within_the_watch, no_wait_covers_a_suspended_host}`.
pub(crate) const KEY_COPY_HOLD: Duration = logkeeper_contract::L_KEY.saturating_add(logkeeper_contract::KEY_WATCH);
// The rate margin of a cached lease is below one second (`key_lease_wait`).
const _: () = {
    use rtdb_effects::plaintext_hold::{PlaintextPlace, fits};
    let margined = KEY_COPY_HOLD.saturating_add(Duration::from_secs(1));
    assert!(fits(margined, PlaintextPlace::SegmentKey) && fits(margined, PlaintextPlace::LeasedUnit));
};

impl WitnessedDeadline {
    /// Bounds leases started before this round, on any reader's clock ([`Witnessed::key_lease_wait`]). Sample after the
    /// last key retirement.
    pub fn after_key_lease(now: Witnessed) -> Result<Self> {
        rtdb_value::lapse::deadline_with_rate_margin(
            now.upper(), KEY_COPY_HOLD, MAX_CLOCK_RATE_PPM,
        ).map(Self::at).ok_or_else(Self::overflow)
    }

    /// Bounds every use of a segment key that was retired before this round, in any process. Sample after the
    /// last retirement. No record gives an upper bound on when a segment was installed (its genesis carries only the
    /// clock of the node that issued it), so this counts from the retirement, which is later.
    ///
    /// Every copy is in Logkeeper: its cache, a page read, a seal and a writer that is cut off alike. It uses a copy for at
    /// most `L_KEY` (30 s) after a proof that the key was live. The bytes are gone by `L_KEY + KEY_WATCH` (35 s) only where
    /// the task that clears them runs. A suspended host or a stalled task keeps them until it runs again, and uses none.
    /// No proof of a retired key is possible. Lean `Erase.SegmentKeyCopies.recorded_hold`.
    pub fn after_segment_key(now: Witnessed) -> Result<Self> {
        Self::after_key_lease(now)
    }

    /// This deadline, and then the time in which a storage request sent before it can still land. A listing after it sees
    /// every object of a writer that stopped by this deadline. No number covers a process that was suspended before it sent
    /// its request. `None` where the timestamp range does not hold that time, so it never passes.
    pub fn after_late_writes(self) -> Option<Self> {
        rtdb_value::lapse::arm(self.as_timestamp(), rtdb_store::register::REQUEST_IN_FLIGHT).map(Self::at)
    }

    /// The deadline `duration` after the witnessed upper bound, so it cannot expire early: Logkeeper's armed deadline
    /// ([`logkeeper_contract::arm_deadline`], Lean `Logkeeper.WitnessedTime.Witness.arm`, laws `ArmSound` and
    /// `ArmTight`), `duration` in whole microseconds rounded up. Refuses `DEADLINE_OVERFLOW` past the timestamp range.
    pub fn after(now: Witnessed, duration: Duration) -> Result<Self> {
        rtdb_value::lapse::arm(now.upper(), duration).map(Self::at).ok_or_else(Self::overflow)
    }

    fn overflow() -> Anomaly {
        Anomaly::from_code(crate::errors::DEADLINE_OVERFLOW, "The witnessed deadline exceeds the timestamp range")
    }

    /// Pacing hint in milliseconds for timer wakeups; never used to decide expiry.
    pub const fn pacing_millis(self) -> i64 {
        time_step::pacing_millis(self.0.0)
    }

    /// Logkeeper's one time judgement ([`logkeeper_contract::judge_witness`]):
    /// `Past` at the witnessed lower bound, `NotYet` at the upper bound,
    /// otherwise `Undetermined`.
    pub fn judge(self, now: Witnessed) -> DeadlineVerdict {
        self.judge_interval(now.lower(), now.upper())
    }
}

/// Due specification for erasure, revoke, and closure obligations.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Due {
    Now,
    By(WitnessedDeadline),
}

/// A single-use online stamp round for a request already present when the round began.
/// An old segment cannot keep a writer alive or authorize its successor, and a stricter
/// clock policy floor installed before consumption is applied before releasing bounds.
pub struct PreparedWitness(Arc<Stamp>);

/// The elected sender owns the measurement. A follower cannot relabel
/// it with its own epoch or clock after the waiting room closes.
#[derive(Debug)]
pub(crate) struct Stamp {
    epoch: rtdb_value::coord::WriterEpoch,
    source: Weak<dyn logkeeper_contract::effects::Monotonic>,
    opening: crate::seat::Opening,
    round: VerifiedClockRound,
}

/// A finite set of single-use intervals. Membership closes before sending the challenge.
pub struct PreparedCohort {
    sample: Arc<Stamp>,
    members: rtdb_value::budget::Fuel,
}

impl Iterator for PreparedCohort {
    type Item = PreparedWitness;

    fn next(&mut self) -> Option<Self::Item> {
        self.members.burn().then(|| PreparedWitness(self.sample.clone()))
    }
}

type WaitingRoom<T> = OnceCell<Result<T>>;

/// One monitor per stand. Only waiting callers own the room, one strong reference each.
/// The async mutex guard hands off the physical round on both completion and cancellation.
#[derive(Debug)]
pub(crate) struct WitnessRounds<T = Arc<Stamp>> {
    flight: Mutex<()>,
    next: parking_lot::Mutex<Weak<WaitingRoom<T>>>,
}

impl<T> Default for WitnessRounds<T> {
    fn default() -> Self {
        Self { flight: Mutex::new(()), next: parking_lot::Mutex::new(Weak::new()) }
    }
}

// Trimming the tail publishes a distinct stand even though its segment is unchanged.
impl<T> Clone for WitnessRounds<T> {
    fn clone(&self) -> Self { Self::default() }
}

enum Admission<'a, T> {
    Lead(MutexGuard<'a, ()>),
    Wait(Arc<WaitingRoom<T>>),
}

impl<T: Clone> WitnessRounds<T> {
    fn enter(&self) -> Admission<'_, T> {
        let mut next = self.next.lock();
        if let Some(room) = next.upgrade() {
            return Admission::Wait(room);
        }
        if let Ok(guard) = self.flight.try_lock() {
            return Admission::Lead(guard);
        }
        let room = Arc::new(OnceCell::new());
        *next = Arc::downgrade(&room);
        Admission::Wait(room)
    }

    async fn collect<F: Future<Output = Result<T>>>(
        &self, challenge: impl FnOnce(usize) -> F,
    ) -> Result<T> {
        match self.enter() {
            Admission::Lead(_guard) => challenge(1).await,
            Admission::Wait(room) => room.get_or_init(|| async {
                let _guard = self.flight.lock().await;
                let members = {
                    let mut next = self.next.lock();
                    // OnceCell elects another initializer if the leader is dropped.
                    // A retry of a closed room must leave a newer waiting room intact.
                    if next.ptr_eq(&Arc::downgrade(&room)) {
                        *next = Weak::new();
                    }
                    Arc::strong_count(&room)
                };
                challenge(members).await
            }).await.clone(),
        }
    }
}

impl crate::segment_log::SeatedLog {
    /// Issue no more subscriptions than the number of already admitted members.
    pub async fn prepare_cohort(&self, members: std::num::NonZeroUsize) -> Result<PreparedCohort> {
        let stand = self.stand();
        let round = self.stamp_round(&stand, members.get()).await?;
        Ok(PreparedCohort { sample: round, members: rtdb_value::budget::Fuel::new(members.get() as u64) })
    }

    /// Collect evidence without changing the ordered clock on a preparation task.
    pub async fn prepare_witness(&self) -> Result<PreparedWitness> {
        let stand = self.stand();
        let round = stand.witnesses.collect(|members| self.stamp_round(&stand, members)).await?;
        Ok(PreparedWitness(round))
    }

    #[cfg(feature = "test-fixtures")]
    pub fn stamp_rounds(&self) -> i64 {
        self.writer.stamp_rounds.load(Ordering::Relaxed)
    }

    async fn stamp_round(&self, stand: &Stand, members: usize) -> Result<Arc<Stamp>> {
        debug_assert!(members > 0);
        #[cfg(feature = "test-fixtures")]
        self.writer.stamp_rounds.fetch_add(1, Ordering::Relaxed);
        if stand.segment.db() != &self.log.db {
            return Err(unwitnessed("the stamp segment belongs to another database"));
        }
        let wall = self.log.wall_gap.as_deref().map(|gap| (gap, gap.begin()));
        let timer = RoundTimer::start(self.log.monotonic.as_ref()).map_err(unwitnessed)?;
        let stamps = self.log.fresh_stamps(&stand.segment).await?;
        let round_time = timer.elapsed_us().map_err(unwitnessed)?;
        let nonce = stamps.nonce.as_ref()
            .ok_or_else(|| unwitnessed("a fresh stamp round has no challenge"))?;
        let round = self.log.take_round(stamps.verify_online_round(
            &stand.segment.genesis.header(),
            nonce,
            self.log.verifier.now(),
            round_time,
            self.log.policy_floor(),
        ))?;
        if let Some((gap, begun)) = wall { gap.end(begun, round.online_bounds()); }
        Ok(Arc::new(Stamp {
            opening: stand.opening(),
            source: Arc::downgrade(&self.log.monotonic),
            epoch: self.epoch,
            round,
        }))
    }
}

/// Passive producer of keeper-witnessed [`Witnessed`] intervals for one database's log.
/// Constructed infallibly from a [`DatabaseLog`] — a `KeeperTime` exists wherever a `DatabaseLog` does and only
/// there. Clones share the monotone retained lower bound.
#[derive(Clone)]
pub struct KeeperTime {
    log: crate::DatabaseLog,
    seat: Option<Arc<crate::segment_log::SeatedLog>>,
    retained: Arc<parking_lot::Mutex<Option<(i64, ClockBounds)>>>,
}

impl KeeperTime {
    pub fn new(log: &crate::DatabaseLog) -> Self {
        Self {
            log: log.clone(),
            seat: None,
            retained: Arc::new(parking_lot::Mutex::new(None)),
        }
    }

    pub fn seated(seat: &crate::segment_log::SeatedLog) -> Self {
        Self { seat: Some(Arc::new(seat.clone())), ..Self::new(&seat.log) }
    }

    pub fn lower(&self) -> Timestamp {
        let required = self.log.policy_floor();
        match *self.retained.lock() {
            Some((lo, policy)) if policy.covers(required) => Timestamp(lo),
            _ => Timestamp::MIN,
        }
    }

    /// [`Self::lower`] as the bound that ends a claim. The least timestamp ends nothing.
    pub fn witnessed_lower(&self) -> WitnessedLower {
        WitnessedLower::from_persisted_widened(self.lower())
    }

    /// Active monotone X-7 policy floor required on every witness answer produced here.
    pub fn policy_floor(&self) -> ClockBounds {
        self.log.policy_floor()
    }

    /// Explicit X-7 clock bounds applied to every witness interval produced here.
    pub fn clock_bounds(&self) -> ClockBounds {
        self.log.clock_bounds()
    }

    /// Called by the FIFO owner after observing a verified ceiling append.
    /// Consumes the seat's already-widened [`SafeLowerBound`] without re-widening,
    /// and updates the local append-ceiling offset ONLY from live online append
    /// observations (never from post-restart replayed evidence). Pre-sync append
    /// stamps never witness durability.
    pub fn observe_append(&self, local_wall_us: i64) {
        let Some(seat) = &self.seat else { return };
        let policy = seat.log.policy_floor();
        let Some((lower, raw)) = seat.witnessed.latest_pending_under(policy) else { return };
        let mut retained = self.retained.lock();
        retain_floor(&mut retained, lower.as_micros(), policy);
        drop(retained);
        seat.writer.observe_append_witness(local_wall_us, raw);
    }

    pub fn cell(&self) -> &logkeeper_contract::CellId { &self.log.db.cell }

    /// The log of `database`, asked through the same pool.
    pub fn log_of(&self, database: uuid::Uuid) -> crate::DatabaseLog { self.log.sibling(database) }

    /// Consume evidence only on its original live seat and segment, re-applying the active
    /// policy floor so any stricter clock policy installed after preparation governs the witness.
    /// A concurrent lower bound survives the meet, even beyond the fresh ceiling.
    pub fn consume(&self, PreparedWitness(sample): PreparedWitness) -> Option<Witnessed> {
        let seat = self.seat.as_ref()?;
        let stand = seat.stand();
        if sample.epoch != seat.epoch
            || !sample.source.ptr_eq(&Arc::downgrade(&self.log.monotonic))
            || !stand.matches_opening(&sample.opening)
            || stand.segment.db() != &self.log.db
            || !stand.is_current_authority()
            || seat.writer.is_withdrawn()
        {
            return None;
        }
        let strengthened = sample.round.strengthen_policy(self.log.policy_floor()).ok()?;
        self.advance_online(strengthened.online_bounds()).ok()
    }

    /// Joins a fresh, unsent round through the shared Logkeeper client.
    pub async fn witness(&self) -> Result<Witnessed> {
        let Some(seat) = &self.seat else { return self.witness_scope().await };
        let stand = seat.stand();
        let round = seat.stamp_round(&stand, 1).await?;
        self.consume(PreparedWitness(round))
            .ok_or_else(|| unwitnessed("the stamp round no longer covers this opening and policy"))
    }

    /// The time to store or to judge a wait by, where this host's wall clock reads `wall_us`: that reading, if the last round
    /// vouches for it. Else it asks the keepers first, and a wall that is still too far from their time gives way to the
    /// instant that has passed for certain. So a wrong clock moves nothing by more than the limit of a round.
    pub async fn wall_time(&self, wall_us: i64) -> Result<Timestamp> {
        if !self.log.reaches(wall_us) { self.witness_scope().await?; }
        Ok(Timestamp(self.log.vouched(wall_us)))
    }

    /// Asks the cell clock for a fresh deadline sample, independent of any writer's segment.
    pub async fn witness_scope(&self) -> Result<Witnessed> {
        self.witness_scope_for_policy(self.log.policy_floor()).await
    }

    /// Asks the cell clock for a fresh deadline sample strengthened to at least `minimum_policy`
    /// (`self.log.policy_floor().join(minimum_policy)`), preserving exact `policy_floor` distinct
    /// from `effective_bounds` and re-strengthening if a stricter policy arrived mid-round.
    pub async fn witness_scope_for_policy(&self, minimum_policy: ClockBounds) -> Result<Witnessed> {
        let round = self.scope_round(minimum_policy).await?;
        self.advance_online(round)
    }

    /// One fresh cell-clock round, verified and strengthened to at least `minimum_policy`, as the keepers answered it:
    /// a Logkeeper witness (`Logkeeper.WitnessedTime.Witness`, floor `earliest_end_us`, ceiling `latest_begin_us`) of a
    /// span that began after the call did, with no retained floor merged in. A judgement that admits on "not yet"
    /// (`judge_witness` at the ceiling) needs exactly this: a fresh witness each time (`before_forget_false`).
    pub async fn scope_round(&self, minimum_policy: ClockBounds) -> Result<OnlineBounds> {
        if !minimum_policy.is_valid() {
            return Err(unwitnessed("the requested clock policy floor is invalid"));
        }
        let requested_floor = self.log.policy_floor().join(minimum_policy);
        let wall = self.log.wall_gap.as_deref().map(|gap| (gap, gap.begin()));
        let timer = RoundTimer::start(self.log.monotonic.as_ref()).map_err(unwitnessed)?;
        let witnessed = self.log.clock.witness(&self.log.scope()).await.map_err(unwitnessed)?;
        let round_time = timer.elapsed_us().map_err(unwitnessed)?;
        let round = self.log.take_round(witnessed.verify_online_round(
            &self.log.db.cell,
            self.log.verifier.now(),
            round_time,
            requested_floor,
        ))?;
        if let Some((gap, begun)) = wall { gap.end(begun, round.online_bounds()); }
        let final_floor = self.log.policy_floor().join(requested_floor);
        let round = round.strengthen_policy(final_floor).map_err(unwitnessed)?;
        Ok(round.online_bounds())
    }

    /// Logkeeper's witnessed-time rule (`Logkeeper.WitnessedTime`): the retained floor, shared across clones, survives
    /// drift (`forget`) and meets the fresh round (`meet`). Honest rounds overlap and finish out of order, so the merged
    /// floor may pass the fresh round's ceiling; that is no clock fault, and the round is never refused for it.
    fn advance_online(&self, online: OnlineBounds) -> Result<Witnessed> {
        let bounded: BoundedInterval = online.into_bounded_interval();
        let span = bounded.real_time();
        let policy_floor = bounded.policy_floor();
        let (lower, upper) = advance_retained(&mut self.retained.lock(), span, policy_floor);
        Witnessed::from_verified_with_policy_and_origin(
            Timestamp(lower),
            Timestamp(upper),
            policy_floor,
            bounded.clock_bounds(),
            bounded.origin(),
        )
    }
}

/// `enclose (meet (forget retained) [lo, hi])` (RTDB Lean `RecordedTime.keeperAdvance`), total.
///
/// The floor is the larger of the fresh `lo` and a retained floor whose policy covers `policy_floor`; a retained floor
/// under a narrower policy is never relabelled under a wider one. When that floor passes `hi`, the ceiling rises to it:
/// every span the meet admits began at or before `hi`, so the raised ceiling stays sound, and [`Witnessed`]'s
/// `lower <= upper`, which the writer's witnessed grant (`rtdb_writer` `grant_witnessed`), `time_window::check_not_before`, fork birth times and the decision
/// frame rely on, holds without refusing an honest overlapping round.
fn advance_retained(retained: &mut Option<(i64, ClockBounds)>, span: RealTimeBounds, policy_floor: ClockBounds) -> (i64, i64) {
    let (lo, hi) = (span.earliest_end_us, span.latest_begin_us);
    let lower = retain_floor(retained, lo, policy_floor);
    (lower, witness_step::enclosing(lower, hi))
}

/// Append and round observations share one drift rule. Keep the provenance
/// of the winning floor, including a covering older policy on an exact tie.
fn retain_floor(retained: &mut Option<(i64, ClockBounds)>, fresh: i64, policy: ClockBounds) -> i64 {
    let covers = retained.is_some_and(|(_, held)| held.covers(policy));
    let (lower, kept) = witness_step::floor(retained.map(|(lo, _)| lo), covers, fresh);
    if !kept { *retained = Some((lower, policy)); }
    lower
}

pub(crate) fn unwitnessed(error: impl std::fmt::Debug) -> Anomaly {
    Anomaly::from_code(crate::errors::UNWITNESSED, format!("The keepers' time witness does not check ({error:?})"))
}

impl crate::DatabaseLog {
    /// The one way from a verified round, of a segment or of the cell, to a time that this process uses. Logkeeper refused it
    /// if the keepers' signed bounds do not meet: the time is unknown, and the caller asks again. A round that tells a time
    /// beyond reach is an incident ([`crate::errors::BEYOND_REACH`]).
    pub(crate) fn take_round(
        &self, round: logkeeper_contract::ReadResult<logkeeper_contract::VerifiedClockRound>,
    ) -> Result<logkeeper_contract::VerifiedClockRound> {
        if let Some(gap) = self.wall_gap.as_deref() {
            let now = self.monotonic.through_suspend().ok_or_else(|| unwitnessed("the clock that counts a suspend is gone"))?;
            let told = round.as_ref().ok().map(|round| round.online_bounds());
            gap.take(told, now, self.clock_bounds().max_rate_ppm)
                .map_err(|beyond| Anomaly::from_code(crate::errors::BEYOND_REACH, beyond.told()))?;
        }
        let round = round.map_err(unwitnessed)?;
        self.observe_clock_bounds(round.signed_bounds());
        Ok(round)
    }

    /// Whether a time that this host's clock proposes may be stored. A process that measures its wall clock holds it to the
    /// limit of a round.
    pub(crate) fn reaches(&self, at_us: i64) -> bool {
        time_step::wall_in_reach(self.wall_gap.as_deref().map(|gap| {
            gap.reaches(at_us, self.monotonic.through_suspend(), self.clock_bounds().max_rate_ppm)
        }))
    }

    /// The time that ends a turn, where this host's wall clock reads `wall_us` ([`crate::wall_gap::WallGap::vouched`]).
    pub(crate) fn vouched(&self, wall_us: i64) -> i64 {
        time_step::vouched_wall(wall_us, self.wall_gap.as_deref().map(|gap| {
            gap.vouched(wall_us, self.monotonic.through_suspend(), self.clock_bounds().max_rate_ppm)
        }))
    }

    /// Keeper-witnessed time from the round a live settlement of `segment` answered `Undecided` with
    /// (`Writer::settle_live`), measured by `timer`, started before the call that ran it: a measurement longer than the
    /// round only widens the interval. The round's nonce was drawn for it, so it is online evidence like a stamp round's.
    pub(crate) fn witness_settle_round(&self, segment: &SegmentRef, round: &Stamps, timer: RoundTimer<'_>) -> Result<Witnessed> {
        let round_time = timer.elapsed_us().map_err(unwitnessed)?;
        if !time_step::same_segment(round.segment.0, segment.id.0) {
            return Err(unwitnessed("the settlement round names another segment"));
        }
        let nonce = round.nonce.as_ref().filter(|nonce| time_step::has_challenge(*nonce))
            .ok_or_else(|| unwitnessed("a settlement round has no challenge"))?;
        let verified = self.take_round(round.verify_online_round(
            &segment.genesis.header(),
            nonce,
            self.verifier.now(),
            round_time,
            self.policy_floor(),
        ))?;
        let verified = verified.strengthen_policy(self.policy_floor()).map_err(unwitnessed)?;
        KeeperTime::new(self).advance_online(verified.online_bounds())
    }

    /// A nonce-bound round of this segment's members, verified by the shared client and at the log boundary.
    pub(crate) async fn fresh_stamps(&self, segment: &SegmentRef) -> Result<Stamps> {
        let stamps = self.segments.stamp(segment).await.map_err(unwitnessed)?;
        let distinct = stamps.keepers();
        let nonce = stamps.nonce.as_ref().filter(|nonce| time_step::has_challenge(*nonce))
            .ok_or_else(|| unwitnessed("a fresh stamp round has no challenge"))?;
        if !time_step::quorum_met(distinct, self.verifier.now().replication().quorum())
            || !time_step::all_distinct(distinct, stamps.stamps.len())
            || !stamps.check(&segment.genesis.header(), Some(nonce), self.verifier.now())
        {
            return Err(unwitnessed("the stamp round does not name a quorum of this segment"));
        }
        Ok(stamps)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// RTDB Lean `RecordedTime.keeperAdvance_answers_honest_overlap`: round A spans `[0, 10]` witnessed `[1, 9]`, round B
    /// spans `[1, 12]` witnessed `[2, 2]`; A is retained first. B is answered, not refused, and stays true of the hull.
    #[test]
    fn an_honest_overlapping_round_is_answered_on_the_retained_floor() {
        let policy = ClockBounds::default();
        let mut retained = None;
        let round = |earliest_end_us, latest_begin_us| RealTimeBounds { earliest_end_us, latest_begin_us, bounds: policy };
        let wide = round(9, 1);
        assert!(wide.enclosing_interval().0 < 8);
        let answer = advance_retained(&mut retained, wide, policy);
        assert_eq!(answer, (9, 9));
        assert!(answer.0 >= 8);
        assert_eq!(retained, Some((9, policy)));
        assert_eq!(advance_retained(&mut retained, round(2, 2), policy), (9, 9));
        assert_eq!(retained, Some((9, policy)));
        assert_eq!(advance_retained(&mut retained, round(4, 20), policy), (9, 20));
        assert_eq!(advance_retained(&mut retained, round(15, 20), policy), (15, 20));
        assert_eq!(retained, Some((15, policy)));
    }

    #[test]
    fn a_commit_time_is_far_ahead_past_the_limit_of_a_round_only() {
        let now = Witnessed::from_verified_with_bounds(Timestamp(100), Timestamp(150), ClockBounds::DEFAULT).unwrap();
        let limit = i64::try_from(crate::wall_gap::TIME_LIMIT_US).unwrap();
        assert!(!now.is_far_behind(Timestamp(i64::MIN)));
        assert!(!now.is_far_behind(Timestamp(150 + limit)));
        assert!(now.is_far_behind(Timestamp(151 + limit)));
        assert!(now.is_far_behind(Timestamp(i64::MAX)));
    }

    #[test]
    fn online_round_cannot_borrow_a_wake_or_a_replacement_clock() {
        use logkeeper_contract::effects::{Monotonic, Pause, Tick};
        struct Samples(std::sync::Mutex<Option<Duration>>);
        impl Monotonic for Samples {
            fn through_suspend(&self) -> Option<Duration> { *self.0.lock().unwrap() }
            fn now(&self) -> Tick { panic!("scheduling ticks cannot measure a round") }
            fn sleep_until(&self, _: Tick) -> Pause<'_> { unreachable!() }
            fn yield_now(&self) -> Pause<'_> { unreachable!() }
            fn cooperate(&self) -> Pause<'_> { unreachable!() }
        }
        let clock = Samples(std::sync::Mutex::new(None));
        assert!(RoundTimer::start(&clock).is_err());
        *clock.0.lock().unwrap() = Some(Duration::ZERO);
        let pending = RoundTimer::start(&clock).unwrap();
        *clock.0.lock().unwrap() = None;
        let replacement = Samples(std::sync::Mutex::new(Some(Duration::ZERO)));
        let fresh = RoundTimer::start(&replacement).unwrap();
        assert!(pending.elapsed_us().is_err());
        *replacement.0.lock().unwrap() = Some(Duration::from_nanos(1001));
        assert_eq!(fresh.elapsed_us().unwrap().micros(), 2);
    }

    #[test]
    fn retained_floor_keeps_covering_ties_and_forgets_incomparable_policies() {
        let a = ClockBounds::new(3_000_000, 3_000_000, 500).unwrap();
        let b = ClockBounds::new(2_000_000, 4_000_000, 500).unwrap();
        let mut retained = Some((9, a));
        assert_eq!(retain_floor(&mut retained, 9, ClockBounds::EXACT), 9);
        assert_eq!(retained, Some((9, a)));
        assert_eq!(retain_floor(&mut retained, 2, b), 2);
        assert_eq!(retained, Some((2, b)));
    }

    #[tokio::test]
    async fn only_live_subscribers_count_when_membership_closes() {
        use futures::{FutureExt, poll};

        let rounds = WitnessRounds::<OnlineBounds>::default();
        let mut first = Box::pin(rounds.collect(|members| {
            assert_eq!(members, 1);
            std::future::pending()
        }));
        assert!(poll!(&mut first).is_pending());
        let subscribe = || rounds.collect(|members| async move {
            assert_eq!(members, 2);
            logkeeper_contract::quorum_online_bounds(&[10, 20], 0, 10, ClockBounds::EXACT)
                .map_err(unwitnessed)
        });
        let mut cancelled = Box::pin(subscribe());
        let mut leader = Box::pin(subscribe());
        let mut follower = Box::pin(subscribe());
        assert!(poll!(&mut cancelled).is_pending());
        assert!(poll!(&mut leader).is_pending());
        assert!(poll!(&mut follower).is_pending());
        drop(cancelled);
        drop(first);
        let time = leader.now_or_never().unwrap().unwrap();
        assert_eq!(follower.now_or_never().unwrap().unwrap(), time);
    }

    #[test]
    fn witnessed_deadline_judges_past_not_yet_and_undetermined() {
        let now = Witnessed::from_verified_with_bounds(Timestamp(100), Timestamp(150), ClockBounds::DEFAULT).unwrap();
        assert_eq!(WitnessedDeadline::from_micros(99).judge(now), DeadlineVerdict::Past);
        assert_eq!(WitnessedDeadline::from_micros(100).judge(now), DeadlineVerdict::Past);
        assert_eq!(WitnessedDeadline::from_micros(101).judge(now), DeadlineVerdict::Undetermined);
        assert_eq!(WitnessedDeadline::from_micros(150).judge(now), DeadlineVerdict::Undetermined);
        assert_eq!(WitnessedDeadline::from_micros(151).judge(now), DeadlineVerdict::NotYet);
    }

    #[test]
    fn witnessed_deadline_after_adds_to_upper_bound_and_rejects_overflow() {
        let now = Witnessed::from_verified_with_bounds(Timestamp(100), Timestamp(200), ClockBounds::DEFAULT).unwrap();
        let deadline = WitnessedDeadline::after(now, Duration::from_micros(50)).unwrap();
        assert_eq!(deadline, WitnessedDeadline::from_micros(250));
        assert_eq!(deadline.judge(now), DeadlineVerdict::NotYet);

        let high = Witnessed::from_verified_with_bounds(Timestamp(i64::MAX - 5), Timestamp(i64::MAX), ClockBounds::DEFAULT).unwrap();
        assert!(WitnessedDeadline::after(high, Duration::from_micros(1)).is_err());
        assert_eq!(WitnessedDeadline::after(high, Duration::ZERO).unwrap(), WitnessedDeadline::from_micros(i64::MAX));
        assert_eq!(WitnessedDeadline::after(now, Duration::from_nanos(50_001)).unwrap(), WitnessedDeadline::from_micros(251),
            "a part microsecond arms one microsecond later, never earlier");
    }

    #[test]
    fn a_wait_for_late_writes_past_the_timestamp_range_never_ends() {
        let in_flight = i64::try_from(rtdb_store::register::REQUEST_IN_FLIGHT.as_micros()).unwrap();
        assert_eq!(WitnessedDeadline::from_micros(100).after_late_writes(), Some(WitnessedDeadline::from_micros(100 + in_flight)));
        assert_eq!(WitnessedDeadline::from_micros(i64::MAX - in_flight + 1).after_late_writes(), None);
    }

    #[test]
    fn regional_key_deadline_covers_slow_readers_until_the_lower_bound_reaches_it() {
        let bounds = ClockBounds::new(120_000_000, 120_000_000, 5_000).unwrap();
        let sample = |lo, hi| Witnessed::from_verified_with_policy_and_origin(
            Timestamp(lo), Timestamp(hi), ClockBounds::DEFAULT, bounds,
            EvidenceOrigin::Online { round_duration_us: 10 },
        ).unwrap();
        let deadline = WitnessedDeadline::after_key_lease(sample(90, 100)).unwrap();
        // `L_KEY + KEY_WATCH`, 35 s, on a clock that runs 5_000 ppm slow.
        let until = 100 + 35_175_880 + i64::try_from(rtdb_value::lapse::LEASE_PRECISION_US).unwrap();
        assert_eq!(deadline.as_micros(), until);
        assert_eq!(deadline.judge(sample(30_000_100, 30_000_101)), DeadlineVerdict::NotYet);
        assert_eq!(deadline.judge(sample(until - 1, until)), DeadlineVerdict::Undetermined);
        assert_eq!(deadline.judge(sample(until, until)), DeadlineVerdict::Past);
        assert!(WitnessedDeadline::after_key_lease(sample(i64::MAX - 1, i64::MAX)).is_err());

        // A collector at the default rate waits as long: its own rate says nothing of a reader under a wider policy,
        // whose 5_000 ppm slow clock still counts less than `L_KEY` when the collector's own wait ends.
        let own = Witnessed::from_verified_with_policy_and_origin(
            Timestamp(90), Timestamp(100), ClockBounds::DEFAULT, ClockBounds::DEFAULT,
            EvidenceOrigin::Online { round_duration_us: 10 },
        ).unwrap();
        assert_eq!(WitnessedDeadline::after_key_lease(own).unwrap().as_micros(), until);
        let short = rtdb_value::lapse::rate_inflated(logkeeper_contract::L_KEY, own.effective_bounds().max_rate_ppm);
        assert!(short.as_micros() * 995_000 / 1_000_000 < logkeeper_contract::L_KEY.as_micros());
        assert!(own.key_lease_wait().as_micros() * 995_000 / 1_000_000 >= KEY_COPY_HOLD.as_micros());
        assert_eq!(WitnessedDeadline::after_segment_key(sample(90, 100)).unwrap(), deadline, "one hold for every leased key");
    }

    #[test]
    fn witnessed_rejects_inverted_interval() {
        let err = Witnessed::from_verified_with_bounds(Timestamp(200), Timestamp(100), ClockBounds::DEFAULT).unwrap_err();
        assert_eq!(err.code.name, "rtdb.clock/unwitnessed");
    }

    #[test]
    fn keeper_time_shares_monotone_lower_bound_across_clones() {
        use logkeeper_contract::{CellId, NodeId, NoRoots, Scope};
        use logkeeper_testkit::{MemoryKeepers, MemorySegmentKeys};

        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(11),
            rtdb_effects::deterministic::FaultPlan::empty(),
        )
        .unwrap();
        det.block_on(async {
            let cell = CellId::new("cell").unwrap();
            let keepers = MemoryKeepers::new(3, 3, 1_000).in_cell(cell.clone()).unwrap();
            let pool = logkeeper_testkit::test_pool("pool");
            let tier = crate::keeper::LogTier::new(
                crate::keeper::KeeperBoundary::standard(keepers.port([1; 32], NodeId(1), cell.clone(), pool.clone()), crate::keeper::Placement::Static(keepers.members())),
                Arc::new(logkeeper::MemoryRegisters::new()),
                cell.clone(),
                pool.clone(),
                1_000,
                logkeeper::LogConfig::new(Duration::from_millis(1_000)),
                keepers.identities(),
                Arc::new(MemorySegmentKeys::new()),
                Arc::new(NoRoots),
                crate::keeper::node_ports(&rtdb_effects::system::effects()),
            )
            .unwrap();
            let scope = Scope { cell, pool: pool.clone() };
            let db_log = crate::PoolLog::new(
                tier.log().unwrap(),
                keepers.identities(),
                crate::CellLimits::TEST_DEFAULT,
                scope,
            )
            .database(uuid::Uuid::from_u128(1));
            let kt = KeeperTime::new(&db_log);
            let clone = kt.clone();
            let first = kt.witness().await.unwrap();
            assert!(first.lower() <= first.upper());
            assert_eq!(first.clock_bounds(), ClockBounds::DEFAULT);
            let min_span = i64::try_from(ClockBounds::DEFAULT.max_ahead_us + ClockBounds::DEFAULT.max_behind_us).unwrap();
            assert!(first.upper().0 - first.lower().0 >= min_span);
            let second = clone.witness().await.unwrap();
            assert!(second.lower() >= first.lower());
            assert!(second.lower() <= second.upper());
        });
    }

    /// A pool's log over `keepers`. With `gap` it holds each time to the limit.
    fn pool_log(keepers: &logkeeper_testkit::MemoryKeepers, gap: Option<Arc<crate::wall_gap::WallGap>>) -> crate::DatabaseLog {
        use logkeeper_contract::{CellId, NoRoots, NodeId, Scope};

        let (cell, pool) = (CellId::new("cell").unwrap(), logkeeper_testkit::test_pool("pool"));
        let tier = crate::keeper::LogTier::new(
            crate::keeper::KeeperBoundary::standard(
                keepers.port([1; 32], NodeId(1), cell.clone(), pool.clone()), crate::keeper::Placement::Static(keepers.members()),
            ),
            Arc::new(logkeeper::MemoryRegisters::new()), cell.clone(), pool.clone(), 1_000,
            logkeeper::LogConfig::new(Duration::from_millis(1_000)), keepers.identities(),
            Arc::new(logkeeper_testkit::MemorySegmentKeys::new()), Arc::new(NoRoots),
            crate::keeper::node_ports(&rtdb_effects::system::effects()),
        ).unwrap();
        let log = crate::PoolLog::new(tier.log().unwrap(), keepers.identities(), crate::CellLimits::TEST_DEFAULT, Scope { cell, pool });
        match gap {
            Some(gap) => log.with_wall_gap(gap),
            None => log,
        }.database(uuid::Uuid::from_u128(2))
    }

    fn three_keepers() -> logkeeper_testkit::MemoryKeepers {
        logkeeper_testkit::MemoryKeepers::new(3, 3, 1_000).in_cell(logkeeper_contract::CellId::new("cell").unwrap()).unwrap()
    }

    #[test]
    fn keeper_time_rejects_three_way_disagreement_beyond_x7_bounds() {
        use logkeeper_contract::KeeperId;

        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(19), rtdb_effects::deterministic::FaultPlan::empty(),
        ).unwrap();
        det.block_on(async {
            let keepers = three_keepers();
            // A minute lies between each two clocks, so no two answers meet.
            keepers.skew(KeeperId(2), 60_000_000);
            keepers.skew(KeeperId(3), 120_000_000);
            let kt = KeeperTime::new(&pool_log(&keepers, None));
            assert_eq!(kt.witness().await.unwrap_err().code, crate::errors::UNWITNESSED);

            // Two clocks that meet tell a time, without the third.
            keepers.skew(KeeperId(1), 120_000_000);
            keepers.restart(KeeperId(1));
            keepers.stop(KeeperId(2));
            let ok = kt.witness().await.unwrap();
            assert!(ok.lower() <= ok.upper());
        });
    }

    /// One keeper is silent and another starts with a clock two years ahead. Its answer once put the time of a database two
    /// years ahead for good.
    #[test]
    fn a_silent_keeper_and_a_fast_one_move_no_time() {
        use logkeeper_contract::KeeperId;
        const YEARS: i64 = 2 * 365 * 86_400 * 1_000_000;

        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(23), rtdb_effects::deterministic::FaultPlan::empty(),
        ).unwrap();
        det.block_on(async {
            let keepers = three_keepers();
            let gap = Arc::new(crate::wall_gap::WallGap::new(
                rtdb_effects::manual::FixedWall::at_micros(keepers.true_now_us()),
            ));
            let kt = KeeperTime::new(&pool_log(&keepers, Some(Arc::clone(&gap))));
            let before = kt.witness().await.unwrap();

            keepers.stop(KeeperId(2));
            keepers.skew(KeeperId(1), YEARS);
            keepers.restart(KeeperId(1));
            assert_eq!(kt.witness().await.unwrap_err().code, crate::errors::UNWITNESSED);
            assert_eq!(gap.beyond_reach(), 0, "one wrong keeper is no incident of this kind");

            // The silent keeper is back: time goes on from where it was.
            keepers.restart(KeeperId(2));
            keepers.stop(KeeperId(1));
            let after = kt.witness().await.unwrap();
            assert!(after.lower() >= before.lower());
            assert!(after.upper().0 < before.upper().0 + 600_000_000);

            // Two wrong keepers that agree are refused by name.
            keepers.skew(KeeperId(2), YEARS);
            keepers.restart(KeeperId(1));
            keepers.restart(KeeperId(2));
            keepers.stop(KeeperId(3));
            assert_eq!(kt.witness().await.unwrap_err().code, crate::errors::BEYOND_REACH);
            assert!(gap.beyond_reach() > 0);
        });
    }

    #[tokio::test]
    async fn prepared_witness_consume_strengthens_under_stricter_policy_and_rejects_fenced_or_withdrawn_seat() {
        use bytes::Bytes;
        use logkeeper_contract::{Birth, CellId, DbId, DbRef, Heads, Next, NoRoots, NodeId, Scope, Sealed};
        use logkeeper_testkit::MemoryLog;
        use rtdb_value::coord::WriterEpoch;

        let world = MemoryLog::world(Duration::from_millis(100));
        world.lock().unwrap().set_time(100_000_000);
        let (cell, pool) = (CellId::new("cell").unwrap(), logkeeper_testkit::test_pool("pool"));
        let handle = Arc::new(MemoryLog::handle(&world, [1; 32], NodeId(1), cell.clone(), pool.clone(), Arc::new(NoRoots)));
        let db = DbRef { cell: cell.clone(), pool: pool.clone(), db: DbId(31) };
        let born = handle.birth(&db, Birth::empty(db.db, Bytes::from_static(b"root"))).await.unwrap();
        let Sealed::Hot { head, writer } = handle.seal(
            logkeeper_contract::SealEnvelope::new(&db, born.version, Next::Hot { checkpoint: None, last_allowed: None }),
        ).await.unwrap() else { panic!("expected hot writer") };
        let scope = Scope { cell, pool };
        let database = uuid::Uuid::from_u128(db.db.0);
        let log = {
            let state = world.lock().unwrap();
            crate::PoolLog::over(rtdb_effects::system::monotonic(), handle, state.segment_keys(), state.identities(), crate::CellLimits::TEST_DEFAULT, scope)
                .database(database)
        };
        let seat_writer = Arc::new(crate::seat::Seat::new(writer, Vec::new(), std::time::Instant::now));
        let seat = crate::segment_log::SeatedLog {
            log: log.clone(),
            writer: Arc::clone(&seat_writer),
            epoch: WriterEpoch(head.version.0),
            witnessed: Arc::new(crate::WitnessedTime::new()),
        };

        let segment = seat.segment();
        let stamps = log.fresh_stamps(&segment).await.unwrap();
        let mut wrong = stamps.nonce.unwrap();
        wrong[0] ^= 1;
        assert!(stamps.verify_online_round(
            &segment.genesis.header(), &wrong, log.verifier.now(), logkeeper_testkit::measured(2), log.policy_floor(),
        ).is_err());
        let mut replacement = seat.clone();
        replacement.epoch = WriterEpoch(head.version.0 + 1);
        assert!(KeeperTime::seated(&replacement).consume(seat.prepare_witness().await.unwrap()).is_none());
        replacement.epoch = seat.epoch;
        replacement.log.monotonic = Arc::new(logkeeper_contract::effects::Host::new());
        let mut cohort = seat.prepare_cohort(std::num::NonZeroUsize::new(2).unwrap()).await.unwrap();
        assert!(KeeperTime::seated(&replacement).consume(cohort.next().unwrap()).is_none());
        assert!(KeeperTime::seated(&seat).consume(cohort.next().unwrap()).is_some());
        assert!(cohort.next().is_none());

        let sample_before = seat.prepare_witness().await.unwrap();
        let baseline = KeeperTime::seated(&seat).consume(sample_before).unwrap();
        assert_eq!(baseline.clock_bounds(), ClockBounds::DEFAULT);

        let previous = seat.prepare_witness().await.unwrap();
        let first = seat.segment().id;
        seat_writer.roll(first, None).await.unwrap();
        assert!(KeeperTime::seated(&seat).consume(previous).is_none());
        let prepared_before_tightening = seat.prepare_witness().await.unwrap();
        seat_writer.forget(&[first]);
        let stricter = ClockBounds::new(3_000_000, 5_000_000, 500).unwrap();
        log.widen_policy_floor(stricter);
        let consumed = KeeperTime::seated(&seat).consume(prepared_before_tightening).unwrap();
        assert_eq!(consumed.clock_bounds(), stricter);
        assert!(consumed.lower() < baseline.lower());
        assert!(consumed.upper() > baseline.upper());

        // Equality at strict deadline upper bound fails strict `< cutoff` (`DeadlineVerdict::Undetermined`, not `NotYet`).
        let strict_cutoff = WitnessedDeadline::from_micros(consumed.upper().0);
        assert_eq!(strict_cutoff.judge(consumed), DeadlineVerdict::Undetermined);
        assert_eq!(WitnessedDeadline::from_micros(consumed.upper().0 + 1).judge(consumed), DeadlineVerdict::NotYet);

        let after_withdraw = seat.prepare_witness().await.unwrap();
        let other_opening = seat.prepare_witness().await.unwrap();
        let held = seat_writer.withdraw().await.unwrap();
        assert!(KeeperTime::seated(&seat).consume(after_withdraw).is_none());
        let reopened = crate::segment_log::SeatedLog {
            writer: Arc::new(crate::seat::Seat::new(held, Vec::new(), std::time::Instant::now)),
            ..seat.clone()
        };
        assert_eq!(seat.segment().id, reopened.segment().id);
        assert!(KeeperTime::seated(&reopened).consume(other_opening).is_none());
        assert!(KeeperTime::seated(&reopened).consume(reopened.prepare_witness().await.unwrap()).is_some());
    }

    #[test]
    fn witnessed_keeps_policy_floor_distinct_from_effective_bounds_and_rejects_uncovered_effective() {
        let wide = ClockBounds::new(120_000_000, 120_000_000, 500).unwrap();
        let mixed = Witnessed::from_verified_with_policy_and_origin(
            Timestamp(10_000),
            Timestamp(20_000),
            ClockBounds::DEFAULT,
            wide,
            EvidenceOrigin::Online { round_duration_us: 10 },
        )
        .unwrap();
        assert_eq!(mixed.policy_floor(), ClockBounds::DEFAULT);
        assert_eq!(mixed.effective_bounds(), wide);
        assert_eq!(mixed.clock_bounds(), wide);
        assert!(!mixed.policy_floor().covers(wide));

        let invalid = Witnessed::from_verified_with_policy_and_origin(
            Timestamp(10_000),
            Timestamp(20_000),
            wide,
            ClockBounds::DEFAULT,
            EvidenceOrigin::Offline,
        )
        .unwrap_err();
        assert_eq!(invalid.code.name, crate::errors::UNWITNESSED.name);
    }

    #[test]
    fn keeper_time_policy_widening_never_relabels_narrow_lower_bound() {
        use logkeeper_contract::{CellId, NodeId, NoRoots, Scope};
        use logkeeper_testkit::{MemoryKeepers, MemorySegmentKeys};

        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(23),
            rtdb_effects::deterministic::FaultPlan::empty(),
        )
        .unwrap();
        det.block_on(async {
            let cell = CellId::new("cell").unwrap();
            let keepers = MemoryKeepers::new(3, 3, 1_000).in_cell(cell.clone()).unwrap();
            let pool = logkeeper_testkit::test_pool("pool");
            let tier = crate::keeper::LogTier::new(
                crate::keeper::KeeperBoundary::standard(
                    keepers.port([1; 32], NodeId(1), cell.clone(), pool.clone()),
                    crate::keeper::Placement::Static(keepers.members()),
                ),
                Arc::new(logkeeper::MemoryRegisters::new()),
                cell.clone(),
                pool.clone(),
                1_000,
                logkeeper::LogConfig::new(Duration::from_millis(1_000)),
                keepers.identities(),
                Arc::new(MemorySegmentKeys::new()),
                Arc::new(NoRoots),
                crate::keeper::node_ports(&rtdb_effects::system::effects()),
            )
            .unwrap();
            let scope = Scope { cell, pool };
            let db_log = crate::PoolLog::new(
                tier.log().unwrap(),
                keepers.identities(),
                crate::CellLimits::TEST_DEFAULT,
                scope,
            )
            .database(uuid::Uuid::from_u128(3));
            let kt = KeeperTime::new(&db_log);

            let narrow = kt.witness_scope().await.unwrap();
            assert_eq!(narrow.policy_floor(), ClockBounds::DEFAULT);

            let wide = ClockBounds::new(120_000_000, 120_000_000, 500).unwrap();
            db_log.widen_policy_floor(wide);
            assert_eq!(kt.lower(), Timestamp::MIN);
            let widened = kt.witness_scope().await.unwrap();
            assert_eq!(widened.policy_floor(), wide);
            assert_eq!(widened.effective_bounds(), wide);
            // Under the 120 s widened policy at the same wall instant, the widened lower bound must
            // drop by ~118.5 s rather than reusing the earlier 1.5 s lower bound under a 120 s label.
            assert!(widened.lower().0 < narrow.lower().0);
            assert!(narrow.lower().0 - widened.lower().0 >= 100_000_000);
        });
    }
}
