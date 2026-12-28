use std::{sync::{Arc, Mutex}, time::Duration};

use rtdb_crypto::{KeyDigest, signed::Signed};
use bijection_effects::{Monotonic, Tick, WallTime};
use rtdb_effects::HeldSince;
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};
use tokio::sync::{Notify, watch};
use rtdb_trust::{
    session::{RoleLease, DatabaseSession},
    policy::{PolicyVersions, PoolPolicy, unavailable},
};
use rtdb_crypto::evidence::{Attestable, Attestation, PoolSigner, PoolSignerSlot};
use crate::token::DatabaseToken;

pub mod signer_watch;

pub const POLICY_REFRESH: Duration = Duration::from_secs(30);
const READ_TIMEOUT: Duration = Duration::from_secs(5);

enum Observation {
    Unobserved,
    Fresh { set: Arc<PoolPolicy>, started: HeldSince, signer: Option<Arc<PoolSigner>> },
    Stale { last: Option<Arc<PoolPolicy>>, required: PolicyVersions },
}

impl Observation {
    fn last(&self) -> Option<&Arc<PoolPolicy>> {
        match self {
            Self::Fresh { set, .. } => Some(set),
            Self::Stale { last, .. } => last.as_ref(),
            Self::Unobserved => None,
        }
    }

    fn versions(&self) -> PolicyVersions {
        self.last().map_or_else(PolicyVersions::default, |set| set.versions())
    }

    fn required(&self) -> PolicyVersions {
        match self {
            Self::Stale { required, .. } => *required,
            _ => self.versions(),
        }
    }
}

/// What the keepers of this process's logs have vouched for.
pub trait WitnessedFloor: Send + Sync {
    /// An instant that has passed for certain, or `None` before the first round of the process.
    fn passed(&self) -> Option<Timestamp>;
}

/// A process without a log. Only its own clocks judge a proof there.
struct Unwitnessed;

impl WitnessedFloor for Unwitnessed {
    fn passed(&self) -> Option<Timestamp> { None }
}

/// The time at which a process judges a bearer. It takes the latest of its wall clock, of what an earlier reading has got to, and
/// of the keepers' witnessed time. So a host whose clock was set back refuses any token that expired by the keepers' time.
pub struct CredentialClock {
    monotonic: Arc<dyn Monotonic>,
    witnessed: Arc<dyn WitnessedFloor>,
    wall_sample: Mutex<Option<(HeldSince, WallTime)>>,
}

impl CredentialClock {
    pub fn new(monotonic: Arc<dyn Monotonic>) -> Self {
        Self::witnessed(monotonic, Arc::new(Unwitnessed))
    }

    /// The clock of a process that asks keepers for the time.
    pub fn witnessed(monotonic: Arc<dyn Monotonic>, witnessed: Arc<dyn WitnessedFloor>) -> Self {
        Self { monotonic, witnessed, wall_sample: Mutex::new(None) }
    }

    /// The sample changes in one step, so its lock goes on after a panic.
    /// Bounds proof use after a rollback and makes verification of the same proof preserve its original cutoff.
    fn proof_sample(&self, wall: WallTime) -> (Tick, WallTime) {
        let mut clock = self.wall_sample.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let now = HeldSince::now(&self.monotonic);
        let wall = self.witnessed.passed().map_or(wall, |passed| wall.max(WallTime::from_micros(passed.0)));
        let prior = (*clock).map(|(sample, then)| {
            let elapsed = sample.elapsed(&self.monotonic).as_nanos().div_ceil(1_000);
            let projected = i128::from(then.as_micros()) + i128::try_from(elapsed).unwrap_or(i128::from(u64::MAX));
            WallTime::from_micros(i64::try_from(projected).unwrap_or(i64::MAX))
        });
        if prior.is_none_or(|last| last < wall) {
            *clock = Some((now, wall));
        }
        (now.tick(), wall.max(prior.unwrap_or(wall)))
    }
}

pub struct PolicyCache {
    monotonic: Arc<dyn Monotonic>,
    observation: watch::Sender<Observation>,
    refresh_requested: Notify,
    proof_clock: Arc<CredentialClock>,
}

impl PolicyCache {
    pub fn new(monotonic: Arc<dyn Monotonic>) -> Self {
        Self::with_proof_clock(Arc::new(CredentialClock::new(monotonic)))
    }

    pub fn with_proof_clock(proof_clock: Arc<CredentialClock>) -> Self {
        let monotonic = Arc::clone(&proof_clock.monotonic);
        Self { monotonic, observation: watch::Sender::new(Observation::Unobserved), refresh_requested: Notify::new(), proof_clock }
    }

    pub fn versions(&self) -> PolicyVersions {
        self.observation.borrow().versions()
    }

    /// The registers hold `versions`: what is observed below them is stale until a read reaches them.
    pub fn roots_rotated(&self, versions: PolicyVersions) {
        self.observe_rotation(versions);
        self.refresh_requested.notify_one();
    }

    fn observe_rotation(&self, versions: PolicyVersions) {
        self.observation.send_if_modified(|observation| {
            let held = observation.required();
            if held.reach(versions) { return false; }
            let required = held.join(versions);
            *observation = Observation::Stale { last: observation.last().cloned(), required };
            true
        });
    }

    pub fn mark_stale(&self) {
        self.observation.send_if_modified(|observation| {
            if matches!(observation, Observation::Stale { .. }) {
                return false;
            }
            *observation = Observation::Stale {
                last: observation.last().cloned(),
                required: observation.required(),
            };
            true
        });
    }

    pub fn install(&self, roots: PoolPolicy, started: HeldSince) {
        self.observation.send_if_modified(|observation| {
            if !roots.versions().reach(observation.required()) { return false; }
            if let Some(last) = observation.last() {
                if last.cell() != roots.cell() || last.pool() != roots.pool()
                    || last.stream().is_some_and(|stream| roots.stream() != Some(stream))
                    || last.roots().issuer().is_some_and(|issuer| roots.roots().issuer() != Some(issuer))
                    || (last.versions().cell == roots.versions().cell && last.roots() != roots.roots())
                    || (last.versions().signer == roots.versions().signer && last.pool_signer() != roots.pool_signer())
                {
                    *observation = Observation::Stale { last: Some(last.clone()), required: roots.versions() };
                    return true;
                }
            }
            let signer = carried_signer(observation, &roots);
            *observation = Observation::Fresh { set: Arc::new(roots), started, signer };
            true
        });
    }

    /// This monitor once its fresh observation reaches `versions`, refreshing it when it does not yet.
    pub async fn for_version(self: &Arc<Self>, versions: PolicyVersions) -> Result<Arc<Self>> {
        if self.snapshot().is_ok_and(|(set, _)| set.versions().reach(versions)) {
            return Ok(Arc::clone(self));
        }
        self.refresh_requested.notify_one();
        let deadline = self.monotonic.now().saturating_add(READ_TIMEOUT);
        tokio::select! {
            biased;
            result = self.wait_for_version(versions) => result?,
            _ = self.monotonic.sleep_until(deadline) => return Err(unavailable()),
        }
        Ok(Arc::clone(self))
    }

    pub async fn wait_for_version(&self, versions: PolicyVersions) -> Result<()> {
        self.observation
            .subscribe()
            .wait_for(|observation| {
                matches!(observation, Observation::Fresh { set, started, .. }
                    if set.versions().reach(versions) && started.until(POLICY_REFRESH, &self.monotonic).is_some())
            })
            .await
            .map(drop)
            .map_err(|_| invalid_grant())
    }

    pub fn install_signer(&self, opened: PoolSigner) -> Result<()> {
        let slot = opened.slot();
        let installed = self.observation.send_if_modified(|observation| {
            let Observation::Fresh { set, started, signer } = observation else {
                return false;
            };
            let fresh = started.until(POLICY_REFRESH, &self.monotonic).is_some();
            if !fresh || set.pool_signer() != Some(&slot) {
                return false;
            }
            *signer = Some(Arc::new(opened));
            true
        });
        if installed { Ok(()) } else { Err(invalid_grant()) }
    }

    pub fn signer(&self) -> Option<Arc<PoolSigner>> {
        match &*self.observation.borrow() {
            Observation::Fresh { started, signer, .. } if started.until(POLICY_REFRESH, &self.monotonic).is_some() => signer.clone(),
            _ => None,
        }
    }

    fn snapshot(&self) -> Result<(Arc<PoolPolicy>, Tick)> {
        match &*self.observation.borrow() {
            Observation::Fresh { set, started, .. } => started.until(POLICY_REFRESH, &self.monotonic)
                .map(|until| (Arc::clone(set), until)).ok_or_else(invalid_grant),
            _ => Err(invalid_grant()),
        }
    }

    pub fn attest<S: Attestable>(&self, statement: S, now: WallTime) -> Result<Signed<Attestation<S>>> {
        self.signer()
            .and_then(|signer| signer.attest(statement, Timestamp(now.as_micros())))
            .ok_or_else(unavailable)
    }

    /// The root set this pool's nodes admit under while the observation is fresh: the cell's grant root set and the
    /// pool's signer slot, public verification material any client may read. A stale or unobserved set is unavailable,
    /// never answered from a superseded observation.
    pub fn observed(&self) -> Result<Arc<PoolPolicy>> {
        Ok(self.snapshot()?.0)
    }

    pub fn pool_signer_slot(&self) -> Result<Option<PoolSignerSlot>> {
        Ok(self.snapshot()?.0.pool_signer().cloned())
    }

    pub fn admit(
        self: &Arc<Self>, token: &DatabaseToken, proved_key: KeyDigest, now: WallTime,
    ) -> Result<DatabaseSession> {
        let (start, upper) = self.proof_clock.proof_sample(now);
        let (policy, until) = self.snapshot()?;
        let role = token.verify(&policy, proved_key, Timestamp(upper.as_micros()))?;
        let remaining = u64::try_from(i128::from(role.expires_at.0) - i128::from(upper.as_micros()))
            .map_err(|_| invalid_grant())?;
        let deadline = start.checked_add(Duration::from_micros(remaining)).ok_or_else(invalid_grant)?;
        let session = DatabaseSession::authenticated(
            self.clone(), policy.pool().clone(), role, Arc::from(token.encode_cbor()), until.min(deadline), deadline,
        );
        session.check(now)?;
        Ok(session)
    }
}

impl RoleLease for PolicyCache {
    fn observe(&self, now: WallTime, expires: WallTime, deadline: Tick) -> Result<(PolicyVersions, Tick)> {
        let (sample, upper) = self.proof_clock.proof_sample(now);
        let (policy, until) = self.snapshot()?;
        let fresh = until.min(deadline);
        let issuer = policy.roots().issuer().ok_or_else(invalid_grant)?;
        if upper >= expires || sample >= fresh || policy.pool_signer().is_some_and(|slot| slot.key() == issuer) {
            return Err(invalid_grant());
        }
        Ok((policy.versions(), fresh))
    }

    fn signer(&self) -> Option<Arc<PoolSigner>> { self.signer() }

    fn signer_installed(&self) -> Result<bool> { Ok(self.pool_signer_slot()?.is_some()) }
}

fn carried_signer(observation: &Observation, roots: &PoolPolicy) -> Option<Arc<PoolSigner>> {
    match observation {
        Observation::Fresh { set, signer, .. } if set.pool_signer() == roots.pool_signer() => signer.clone(),
        _ => None,
    }
}

fn invalid_grant() -> Anomaly {
    Anomaly::from_code(rtdb_trust::errors::WORKLOAD_GRANT, "Database role unavailable or expired")
}
