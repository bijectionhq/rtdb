//! Keeper-witnessed decision time (`Witnessed`), persisted deadlines (`WitnessedDeadline`, `Verdict`, `Due`),
//! and the sole producer (`KeeperTime`), built infallibly from a [`DatabaseLog`].

use std::{
    sync::{
        Arc,
        atomic::{AtomicI64, Ordering},
    },
    time::Duration,
};

use logkeeper_contract::{Clock, IdentityVerifier, Scope, TimeWitness};
use rtdb_effects::Entropy;
use rtdb_value::{
    error::{Anomaly, Result},
    timestamp::Timestamp,
};
use serde::{Deserialize, Serialize};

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

/// Passive producer of keeper-witnessed [`Witnessed`] intervals for one database's log.
/// Constructed infallibly from a [`DatabaseLog`] — a `KeeperTime` exists wherever a `DatabaseLog` does and only
/// there. Clones share the monotone retained lower bound.
#[derive(Clone)]
pub struct KeeperTime {
    clock: Arc<dyn Clock>,
    scope: Scope,
    verifier: Arc<dyn IdentityVerifier>,
    lower: Arc<AtomicI64>,
}

impl KeeperTime {
    pub fn new(log: &crate::DatabaseLog) -> Self {
        Self {
            clock: Arc::clone(&log.clock),
            scope: log.scope(),
            verifier: Arc::clone(&log.verifier),
            lower: Arc::new(AtomicI64::new(i64::MIN)),
        }
    }

    /// Asks the keepers for a verified witness over `challenge`.
    /// Updates and enforces the monotone retained lower bound.
    pub async fn witness(&self, challenge: [u8; 32]) -> Result<Witnessed> {
        let time = self.checked_round(challenge).await?;
        self.advance(time.lo, time.hi)
    }

    pub(crate) async fn checked_round(&self, challenge: [u8; 32]) -> Result<TimeWitness> {
        self.clock.witness(&self.scope, challenge).await.map_err(unwitnessed)?
            .check(&self.scope.cell, &challenge, self.verifier.as_ref())
            .map_err(unwitnessed)
    }

    /// Draws a fresh 32-byte challenge from `entropy` and asks the keepers for a verified witness over it.
    pub async fn fresh(&self, entropy: &dyn Entropy) -> Result<Witnessed> {
        let mut challenge = [0u8; 32];
        entropy.fill_bytes(&mut challenge)?;
        self.witness(challenge).await
    }

    /// Asks the log for a bounded time interval, which may reuse a recently verified keeper round within the
    /// provider's reuse window. Updates and enforces the monotone retained lower bound.
    pub async fn bounded(&self) -> Result<Witnessed> {
        let witnessed = self.clock.bounded_time(&self.scope).await.map_err(unwitnessed)?;
        let lower = self.lower.fetch_max(witnessed.time.lo, Ordering::Relaxed).max(witnessed.time.lo);
        if lower > witnessed.time.hi {
            return Err(unwitnessed("the interval precedes an already witnessed lower bound"));
        }
        Witnessed::from_verified(Timestamp(lower), Timestamp(witnessed.time.hi))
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

/// 32 random bytes: a witness nonce, fresh for each ask, so no keeper answer is replayed into it.
pub fn fresh_nonce() -> [u8; 32] {
    let mut nonce = [0u8; 32];
    nonce[..16].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
    nonce[16..].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
    nonce
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn two_fresh_nonces_differ_and_are_32_bytes() {
        let first = fresh_nonce();
        let second = fresh_nonce();
        assert_eq!(first.len(), 32);
        assert_eq!(second.len(), 32);
        assert_ne!(first, second);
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
        use logkeeper_contract::{CellId, NodeId, NoRoots, PoolId};
        use logkeeper_testkit::{MemoryKeepers, MemorySegmentKeys};

        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(11),
            rtdb_effects::deterministic::FaultPlan::empty(),
        )
        .unwrap();
        let effects = det.effects();
        det.block_on(async {
            let cell = CellId::new("cell").unwrap();
            let keepers = MemoryKeepers::new(3, 3, 1_000).in_cell(cell.clone()).unwrap();
            let pool = PoolId::new("pool").unwrap();
            let tier = crate::keeper::LogTier::new(
                keepers.port([1; 32], NodeId(1), cell.clone(), pool.clone()),
                Arc::new(logkeeper::MemoryRegisters::new()),
                crate::keeper::Placement::Static(keepers.members()),
                cell.clone(),
                logkeeper_testkit::test_domain(),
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
            let first = kt.fresh(effects.entropy().as_ref()).await.unwrap();
            assert!(first.lower() <= first.upper());
            let second = clone.bounded().await.unwrap();
            assert!(second.lower() >= first.lower());
            assert!(second.lower() <= second.upper());
        });
    }
}
