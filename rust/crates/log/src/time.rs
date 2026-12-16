//! Keeper-witnessed decision time (`Witnessed`), persisted deadlines (`WitnessedDeadline`, `Verdict`, `Due`),
//! and the sole producer (`KeeperTime`), built infallibly from a [`DatabaseLog`].

use std::{
    sync::{
        Arc, Weak,
        atomic::{AtomicI64, Ordering},
    },
    time::Duration,
};

use logkeeper_contract::{SegmentRef, Stamps, TimeWitness};
use rtdb_value::{
    error::{Anomaly, Result},
    timestamp::Timestamp,
};
use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex, MutexGuard, OnceCell};

use crate::seat::Stand;

/// A keeper-witnessed `[lower, upper]` interval in microseconds since the Unix epoch.
/// Its constructor is private to `rtdb-log` and reachable only by verifying a keeper answer.
/// No host wall clock, monotonic tick, or raw `Timestamp` converts into it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Witnessed {
    lower: Timestamp,
    upper: Timestamp,
}

impl Witnessed {
    pub(crate) fn from_verified(lower: Timestamp, upper: Timestamp) -> Result<Self> {
        if lower > upper {
            return Err(unwitnessed("the witnessed lower bound exceeds its upper bound"));
        }
        Ok(Self { lower, upper })
    }

    pub const fn lower(self) -> Timestamp {
        self.lower
    }

    pub const fn upper(self) -> Timestamp {
        self.upper
    }
}

/// Three-valued judgement of a [`WitnessedDeadline`] against a [`Witnessed`] interval.
/// Callers must handle [`Verdict::Undetermined`] explicitly.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    /// `now.lower() >= deadline`: the deadline is guaranteed reached or passed.
    Past,
    /// `now.upper() < deadline`: the deadline is guaranteed strictly in the future.
    NotYet,
    /// `now.lower() < deadline && deadline <= now.upper()`: the witnessed interval straddles the deadline.
    Undetermined,
}

/// A persisted deadline judged only against keeper-witnessed [`Witnessed`] time.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct WitnessedDeadline(Timestamp);

impl WitnessedDeadline {
    pub const fn at(timestamp: Timestamp) -> Self {
        Self(timestamp)
    }

    pub const fn from_micros(micros: i64) -> Self {
        Self(Timestamp(micros))
    }

    /// Computes a deadline `duration` after the witnessed upper bound so the deadline cannot expire early.
    pub fn after(now: Witnessed, duration: Duration) -> Result<Self> {
        let delta = i64::try_from(duration.as_micros()).map_err(|_| {
            Anomaly::from_code(crate::errors::DEADLINE_OVERFLOW, "The witnessed deadline duration exceeds the timestamp range")
        })?;
        let micros = now.upper().0.checked_add(delta).ok_or_else(|| {
            Anomaly::from_code(crate::errors::DEADLINE_OVERFLOW, "The witnessed deadline exceeds the timestamp range")
        })?;
        Ok(Self(Timestamp(micros)))
    }

    pub const fn as_timestamp(self) -> Timestamp {
        self.0
    }

    pub const fn as_micros(self) -> i64 {
        self.0.0
    }

    /// Pacing hint in milliseconds for timer wakeups; never used to decide expiry.
    pub const fn pacing_millis(self) -> i64 {
        self.0.0.div_euclid(1_000)
    }

    pub fn judge(self, now: Witnessed) -> Verdict {
        if now.lower() >= self.0 {
            Verdict::Past
        } else if now.upper() < self.0 {
            Verdict::NotYet
        } else {
            Verdict::Undetermined
        }
    }
}

/// Due specification for erasure, revoke, and closure obligations.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Due {
    Now,
    By(WitnessedDeadline),
}

/// A single-use stamp round for a request already present when the round began.
/// An old segment cannot keep a writer alive or authorize its successor.
pub struct PreparedWitness {
    stand: Weak<Stand>,
    lo: i64,
    hi: i64,
}

/// A finite set of single-use intervals. Membership closes before sending the challenge.
pub struct PreparedCohort {
    sample: PreparedWitness,
    remaining: usize,
}

impl Iterator for PreparedCohort {
    type Item = PreparedWitness;

    fn next(&mut self) -> Option<Self::Item> {
        self.remaining = self.remaining.checked_sub(1)?;
        Some(PreparedWitness { stand: self.sample.stand.clone(), lo: self.sample.lo, hi: self.sample.hi })
    }
}

type WaitingRoom = OnceCell<Result<TimeWitness>>;

/// One monitor per stand. Only waiting callers own the room, one strong reference each.
/// The async mutex guard hands off the physical round on both completion and cancellation.
#[derive(Debug, Default)]
pub(crate) struct WitnessRounds {
    flight: Mutex<()>,
    next: parking_lot::Mutex<Weak<WaitingRoom>>,
}

// Trimming the tail publishes a distinct stand even though its segment is unchanged.
impl Clone for WitnessRounds {
    fn clone(&self) -> Self { Self::default() }
}

enum Admission<'a> {
    Lead(MutexGuard<'a, ()>),
    Wait(Arc<WaitingRoom>),
}

impl WitnessRounds {
    fn enter(&self) -> Admission<'_> {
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

    async fn collect<F: Future<Output = Result<TimeWitness>>>(
        &self, challenge: impl FnOnce(usize) -> F,
    ) -> Result<TimeWitness> {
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
        let time = self.stamp_round(&stand, members.get()).await?;
        Ok(PreparedCohort { sample: PreparedWitness::new(&stand, time), remaining: members.get() })
    }

    /// Collect evidence without changing the ordered clock on a preparation task.
    pub async fn prepare_witness(&self) -> Result<PreparedWitness> {
        let stand = self.stand();
        let time = stand.witnesses.collect(|members| self.stamp_round(&stand, members)).await?;
        Ok(PreparedWitness::new(&stand, time))
    }

    #[cfg(feature = "test-fixtures")]
    pub fn stamp_rounds(&self) -> i64 {
        self.writer.stamp_rounds.load(Ordering::Relaxed)
    }

    async fn stamp_round(&self, stand: &Stand, members: usize) -> Result<TimeWitness> {
        debug_assert!(members > 0);
        #[cfg(feature = "test-fixtures")]
        self.writer.stamp_rounds.fetch_add(1, Ordering::Relaxed);
        let stamps = self.log.fresh_stamps(&stand.segment).await?;
        Ok(TimeWitness::of(stamps.stamps.iter().map(|stamp| stamp.at_us)))
    }
}

impl PreparedWitness {
    fn new(stand: &Arc<Stand>, time: TimeWitness) -> Self {
        Self { stand: Arc::downgrade(stand), lo: time.lo, hi: time.hi }
    }
}

/// Passive producer of keeper-witnessed [`Witnessed`] intervals for one database's log.
/// Constructed infallibly from a [`DatabaseLog`] — a `KeeperTime` exists wherever a `DatabaseLog` does and only
/// there. Clones share the monotone retained lower bound.
#[derive(Clone)]
pub struct KeeperTime {
    log: crate::DatabaseLog,
    seat: Option<Arc<crate::segment_log::SeatedLog>>,
    lower: Arc<AtomicI64>,
}

impl KeeperTime {
    pub fn new(log: &crate::DatabaseLog) -> Self {
        Self { log: log.clone(), seat: None, lower: Arc::new(AtomicI64::new(i64::MIN)) }
    }

    pub fn seated(seat: &crate::segment_log::SeatedLog) -> Self {
        Self { seat: Some(Arc::new(seat.clone())), ..Self::new(&seat.log) }
    }

    pub fn lower(&self) -> Timestamp {
        Timestamp(self.lower.load(Ordering::Relaxed))
    }

    /// Called by the FIFO owner after observing a verified ceiling append.
    /// A lagging quorum cannot lower the retained clock or invalidate a committed append.
    pub fn observe_append(&self, local_wall_us: i64) {
        if let Some(seat) = &self.seat && let Some(time) = seat.witnessed.latest() {
            // An older append can finish behind a newer Stamp. Keep its lower bound only.
            let _ = self.advance(time.lo, time.hi);
            seat.writer.observe_append_witness(local_wall_us, time);
        }
    }

    pub fn cell(&self) -> &logkeeper_contract::CellId { &self.log.db.cell }

    /// Consume evidence only on its original live seat and segment.
    /// A concurrent lower bound beyond the interval requires another fresh round.
    pub fn consume(&self, sample: PreparedWitness) -> Option<Witnessed> {
        let stand = self.seat.as_ref()?.stand();
        if !Arc::ptr_eq(&stand, &sample.stand.upgrade()?) || stand.fence_seen() || stand.unknown_seen() {
            return None;
        }
        self.advance(sample.lo, sample.hi).ok()
    }

    /// Joins a fresh, unsent round through the shared Logkeeper client.
    pub async fn witness(&self) -> Result<Witnessed> {
        let Some(seat) = &self.seat else { return self.witness_scope().await };
        let time = seat.stamp_round(&seat.stand(), 1).await?;
        self.advance(time.lo, time.hi)
    }

    /// Asks the cell clock for a fresh deadline sample, independent of any writer's segment.
    pub async fn witness_scope(&self) -> Result<Witnessed> {
        let time = self.log.clock.witness(&self.log.scope()).await.map_err(unwitnessed)?
            .check(&self.log.db.cell, self.log.verifier.as_ref()).map_err(unwitnessed)?;
        self.advance(time.lo, time.hi)
    }

    fn advance(&self, lo: i64, hi: i64) -> Result<Witnessed> {
        let lower = self.lower.fetch_max(lo, Ordering::Relaxed).max(lo);
        if lower > hi {
            return Err(unwitnessed("the interval precedes an already witnessed lower bound"));
        }
        Witnessed::from_verified(Timestamp(lower), Timestamp(hi))
    }
}

pub(crate) fn unwitnessed(error: impl std::fmt::Debug) -> Anomaly {
    Anomaly::from_code(crate::errors::UNWITNESSED, format!("The keepers' time witness does not check ({error:?})"))
}

impl crate::DatabaseLog {
    /// Signed copies of a checkpoint's exact chain point, when its segment can still be stamped.
    /// The checkpoint's own Sealed evidence also carries a time floor after its keepers are gone.
    pub async fn checkpoint_stamps(&self, checkpoint: &logkeeper_contract::Checkpoint) -> Stamps {
        let header = checkpoint.genesis();
        let id = header.id();
        let Ok(segment) = self.segments.genesis(id, &header.members).await else { return Stamps::empty(id) };
        let Ok(mut stamps) = self.fresh_stamps(&segment).await else { return Stamps::empty(id) };
        stamps.stamps.retain(|stamp| stamp.accepted == checkpoint.through && stamp.chain == checkpoint.chain);
        stamps
    }

    /// A nonce-bound round of this segment's members, verified by the shared client and at the log boundary.
    pub(crate) async fn fresh_stamps(&self, segment: &SegmentRef) -> Result<Stamps> {
        let stamps = self.segments.stamp(segment).await.map_err(unwitnessed)?;
        let distinct = stamps.keepers();
        let nonce = stamps.nonce.as_ref().filter(|nonce| **nonce != [0; 32])
            .ok_or_else(|| unwitnessed("a fresh stamp round has no challenge"))?;
        if distinct < self.verifier.replication().quorum() || distinct != stamps.stamps.len()
            || !stamps.check(&segment.genesis.header(), Some(nonce), self.verifier.as_ref())
        {
            return Err(unwitnessed("the stamp round does not name a quorum of this segment"));
        }
        Ok(stamps)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn only_live_subscribers_count_when_membership_closes() {
        use futures::{FutureExt, poll};

        let rounds = WitnessRounds::default();
        let mut first = Box::pin(rounds.collect(|members| {
            assert_eq!(members, 1);
            std::future::pending()
        }));
        assert!(poll!(&mut first).is_pending());
        let subscribe = || rounds.collect(|members| async move {
            assert_eq!(members, 2);
            Ok(TimeWitness { lo: 10, hi: 20 })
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
        let now = Witnessed::from_verified(Timestamp(100), Timestamp(150)).unwrap();
        assert_eq!(WitnessedDeadline::from_micros(99).judge(now), Verdict::Past);
        assert_eq!(WitnessedDeadline::from_micros(100).judge(now), Verdict::Past);
        assert_eq!(WitnessedDeadline::from_micros(101).judge(now), Verdict::Undetermined);
        assert_eq!(WitnessedDeadline::from_micros(150).judge(now), Verdict::Undetermined);
        assert_eq!(WitnessedDeadline::from_micros(151).judge(now), Verdict::NotYet);
    }

    #[test]
    fn witnessed_deadline_after_adds_to_upper_bound_and_rejects_overflow() {
        let now = Witnessed::from_verified(Timestamp(100), Timestamp(200)).unwrap();
        let deadline = WitnessedDeadline::after(now, Duration::from_micros(50)).unwrap();
        assert_eq!(deadline, WitnessedDeadline::from_micros(250));
        assert_eq!(deadline.judge(now), Verdict::NotYet);

        let high = Witnessed::from_verified(Timestamp(i64::MAX - 5), Timestamp(i64::MAX)).unwrap();
        assert!(WitnessedDeadline::after(high, Duration::from_micros(1)).is_err());
    }

    #[test]
    fn witnessed_rejects_inverted_interval() {
        let err = Witnessed::from_verified(Timestamp(200), Timestamp(100)).unwrap_err();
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
            let second = clone.witness().await.unwrap();
            assert!(second.lower() >= first.lower());
            assert!(second.lower() <= second.upper());
        });
    }
}
