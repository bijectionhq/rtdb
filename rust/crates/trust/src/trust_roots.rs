use std::{sync::Arc, time::Duration};

use rtdb_effects::{Monotonic, Tick, WallTime};
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, timestamp::Timestamp};
use rtdb_crypto::signed::Signed;
use tokio::sync::{Notify, watch};

use crate::capability::{Attestable, Attestation, Chain, PoolSigner, DUE_ROOT_ID, Root, RootSet, Target};

pub mod follower;

pub const ROOT_SET_REFRESH: Duration = Duration::from_secs(30);
const READ_TIMEOUT: Duration = Duration::from_secs(1);

enum Observation {
    Unobserved,
    Fresh { set: Arc<RootSet>, until: Tick, signer: Option<Arc<PoolSigner>> },
    Stale { last: Option<Arc<RootSet>>, required: u64 },
}

impl Observation {
    fn last(&self) -> Option<&Arc<RootSet>> {
        match self {
            Self::Fresh { set, .. } => Some(set),
            Self::Stale { last, .. } => last.as_ref(),
            Self::Unobserved => None,
        }
    }

    fn version(&self) -> u64 {
        self.last().map_or(0, |set| set.version)
    }

    fn required(&self) -> u64 {
        match self {
            Self::Stale { required, .. } => *required,
            _ => self.version(),
        }
    }
}

pub struct TrustRootFreshness {
    monotonic: Arc<dyn Monotonic>,
    observation: watch::Sender<Observation>,
    refresh_requested: Notify,
}

impl TrustRootFreshness {
    pub fn new(monotonic: Arc<dyn Monotonic>) -> Self {
        Self { monotonic, observation: watch::Sender::new(Observation::Unobserved), refresh_requested: Notify::new() }
    }

    pub fn version(&self) -> u64 {
        self.observation.borrow().version()
    }

    pub fn roots_rotated(&self, version: u64) {
        self.observe_rotation(version);
        self.refresh_requested.notify_one();
    }

    fn observe_rotation(&self, version: u64) {
        self.observation.send_if_modified(|observation| {
            if version <= observation.required() {
                return false;
            }
            *observation = Observation::Stale { last: observation.last().cloned(), required: version };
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

    pub fn install(&self, roots: RootSet, read_started: Tick) {
        let until = read_started.saturating_add(ROOT_SET_REFRESH);
        self.observation.send_if_modified(|observation| {
            if roots.version < observation.required() {
                return false;
            }
            if observation.last().is_some_and(|last| roots.version == last.version && roots != **last) {
                *observation = Observation::Stale { last: observation.last().cloned(), required: roots.version };
                return true;
            }
            let signer = match observation {
                Observation::Fresh { set, signer, .. }
                    if set.roots.get(DUE_ROOT_ID) == roots.roots.get(DUE_ROOT_ID) => signer.clone(),
                _ => None,
            };
            *observation = Observation::Fresh { set: Arc::new(roots), until, signer };
            true
        });
    }

    pub async fn for_version(self: &Arc<Self>, version: u64) -> Result<Arc<Self>> {
        if self.snapshot().is_ok_and(|set| set.version >= version) {
            return Ok(Arc::clone(self));
        }
        self.refresh_requested.notify_one();
        let deadline = self.monotonic.now().saturating_add(READ_TIMEOUT);
        tokio::select! {
            biased;
            result = self.wait_for_version(version) => result?,
            _ = self.monotonic.sleep_until(deadline) => return Err(unavailable()),
        }
        Ok(Arc::clone(self))
    }

    pub async fn wait_for_version(&self, version: u64) -> Result<()> {
        self.observation.subscribe().wait_for(|observation| {
            matches!(observation, Observation::Fresh { set, until, .. }
                if set.version >= version && self.monotonic.now() < *until)
        }).await.map(drop).map_err(|_| invalid_grant())
    }

    pub fn install_signer(&self, opened: PoolSigner) -> Result<()> {
        let root = opened.root();
        let installed = self.observation.send_if_modified(|observation| {
            let Observation::Fresh { set, until, signer } = observation else { return false; };
            if self.monotonic.now() >= *until || set.roots.get(DUE_ROOT_ID) != Some(&root) {
                return false;
            }
            *signer = Some(Arc::new(opened));
            true
        });
        if installed { Ok(()) } else { Err(invalid_grant()) }
    }

    pub fn signer(&self) -> Option<Arc<PoolSigner>> {
        match &*self.observation.borrow() {
            Observation::Fresh { until, signer, .. } if self.monotonic.now() < *until => signer.clone(),
            _ => None,
        }
    }

    fn snapshot(&self) -> Result<(Arc<RootSet>, Tick)> {
        match &*self.observation.borrow() {
            Observation::Fresh { set, until, .. } if self.monotonic.now() < *until => Ok((Arc::clone(set), *until)),
            _ => Err(invalid_grant()),
        }
    }

    pub fn issue_due(
        &self, cell: &str, pool: &str, database: [u8; 16], certificate: [u8; 32], now: WallTime,
    ) -> Result<Chain> {
        self.signer().and_then(|signer| signer.issue(cell, pool, database, certificate, Timestamp(now.as_micros())))
            .ok_or_else(unavailable)
    }

    pub fn attest<S: Attestable>(&self, statement: S, now: WallTime) -> Result<Signed<Attestation<S>>> {
        self.signer().and_then(|signer| signer.attest(statement, Timestamp(now.as_micros()))).ok_or_else(unavailable)
    }

    pub fn due_root(&self) -> Result<Option<Root>> {
        Ok(self.snapshot()?.0.roots.get(DUE_ROOT_ID).cloned())
    }

    pub fn admit(
        self: &Arc<Self>, chain: &Chain, target: Target<'_>, certificate: [u8; 32], now: WallTime,
    ) -> Result<CapabilityAdmission> {
        let (roots, fresh_until) = self.snapshot()?;
        let root = roots.roots.get(&chain.root_id).ok_or_else(invalid_grant)?;
        let expires_at = chain.admit(root, target, certificate, Timestamp(now.as_micros())).ok_or_else(invalid_grant)?;
        let admitted = CapabilityAdmission {
            roots: self.clone(),
            id: chain.root_id.clone(),
            version: chain.root_version,
            expires_at: WallTime::from_micros(expires_at.0),
            fresh_until,
        };
        admitted.check(now)?;
        Ok(admitted)
    }
}

#[derive(Clone)]
pub struct CapabilityAdmission {
    roots: Arc<TrustRootFreshness>,
    id: String,
    version: u64,
    expires_at: WallTime,
    fresh_until: Tick,
}

impl CapabilityAdmission {
    pub fn expires_at(&self) -> WallTime {
        self.expires_at
    }

    pub fn fresh_until(&self) -> Tick {
        self.fresh_until
    }

    pub fn check(&self, now: WallTime) -> Result<()> {
        self.observed_roots(now).map(drop)
    }

    pub fn observed_roots(&self, now: WallTime) -> Result<Arc<RootSet>> {
        if now >= self.expires_at { return Err(invalid_grant()); }
        let (observed, _) = self.roots.snapshot()?;
        if observed.roots.get(&self.id).is_none_or(|root| root.version != self.version) {
            return Err(invalid_grant());
        }
        Ok(observed)
    }
}

impl std::fmt::Debug for CapabilityAdmission {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CapabilityAdmission")
            .field("version", &self.version)
            .field("expires_at", &self.expires_at)
            .field("fresh_until", &self.fresh_until)
            .finish()
    }
}

pub fn unavailable() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/grant-roots", "Pool grant trust roots are unavailable")
}

fn invalid_grant() -> Anomaly {
    Anomaly::new(AnomalyCategory::Forbidden, "rtdb.auth/workload-grant", "The capability cannot be admitted under the observed roots")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};

    fn set(due: &PoolSigner, version: u64) -> RootSet {
        RootSet { version, roots: BTreeMap::from([("root".into(), due.root())]) }
    }

    fn cached(monotonic: Arc<dyn Monotonic>) -> (Arc<TrustRootFreshness>, CapabilityAdmission) {
        let now = monotonic.now();
        let cached = Arc::new(TrustRootFreshness::new(monotonic));
        cached.install(set(&PoolSigner::new(1, &[1; 32]), 1), now);
        let live = CapabilityAdmission {
            roots: cached.clone(),
            id: "root".into(),
            version: 1,
            expires_at: WallTime::from_micros(60_000_000),
            fresh_until: now.saturating_add(ROOT_SET_REFRESH),
        };
        (cached, live)
    }

    #[test]
    fn observing_a_rotation_invalidates_already_admitted_grants_immediately() {
        let det = DeterministicEffects::new(Seed(1), FaultPlan::empty()).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        let (cached, live) = cached(Arc::clone(&monotonic));
        assert!(live.check(WallTime::from_micros(1)).is_ok());
        cached.observe_rotation(2);
        assert!(live.check(WallTime::from_micros(1)).is_err());
        cached.install(set(&PoolSigner::new(2, &[2; 32]), 2), monotonic.now());
        assert!(live.check(WallTime::from_micros(1)).is_err());
        cached.install(set(&PoolSigner::new(1, &[1; 32]), 1), monotonic.now());
        assert_eq!(cached.version(), 2);
    }

    #[test]
    fn missing_the_feed_never_extends_trust_past_the_backstop() {
        let det = DeterministicEffects::new(Seed(2), FaultPlan::empty()).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        det.block_on(async move {
            let (cached, live) = cached(Arc::clone(&monotonic));
            monotonic.sleep(ROOT_SET_REFRESH - Duration::from_secs(1)).await;
            assert!(live.check(WallTime::from_micros(29_000_000)).is_ok());
            monotonic.sleep(Duration::from_secs(1)).await;
            assert!(live.check(WallTime::from_micros(30_000_000)).is_err());
            cached.install(set(&PoolSigner::new(2, &[2; 32]), 2), monotonic.now());
            assert!(live.check(WallTime::from_micros(30_000_000)).is_err());
        });
    }

    #[test]
    fn observing_a_due_root_rotation_invalidates_previously_admitted_tickets() {
        let det = DeterministicEffects::new(Seed(3), FaultPlan::empty()).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        let roots = Arc::new(TrustRootFreshness::new(Arc::clone(&monotonic)));
        let first = PoolSigner::new(1, &[1; 32]);
        let second = PoolSigner::new(2, &[2; 32]);
        let installed = RootSet::default().activate_signer(first.root()).unwrap();
        roots.install(installed.clone(), monotonic.now());
        let (db, cert, now) = ([1; 16], [2; 32], WallTime::from_micros(1));
        let target = Target::Database(db, &[0]);
        let ticket = first.issue("cell", "pool", db, cert, Timestamp(now.as_micros())).unwrap();
        let admitted = roots.admit(&ticket, target, cert, now).unwrap();
        roots.observe_rotation(2);
        assert!(admitted.check(now).is_err());
        assert!(roots.admit(&ticket, target, cert, now).is_err());
        roots.install(installed.activate_signer(second.root()).unwrap(), monotonic.now());
        assert!(admitted.check(now).is_err());
        assert!(roots.admit(&ticket, target, cert, now).is_err());
        assert!(roots.admit(&second.issue("cell", "pool", db, cert, Timestamp(now.as_micros())).unwrap(), target, cert, now).is_ok());
    }

    #[test]
    fn rotation_withdraws_the_signer_and_wakes_waiters_only_for_fresh_roots() {
        let det = DeterministicEffects::new(Seed(4), FaultPlan::empty()).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        det.block_on(async move {
            let monitor = TrustRootFreshness::new(Arc::clone(&monotonic));
            let first = PoolSigner::new(1, &[1; 32]);
            let second = PoolSigner::new(2, &[2; 32]);
            let initial = RootSet::default().activate_signer(first.root()).unwrap();
            let next = initial.activate_signer(second.root()).unwrap();
            monitor.install(initial.clone(), monotonic.now());
            assert!(monitor.install_signer(PoolSigner::new(1, &[9; 32])).is_err());
            assert_eq!(monitor.due_root().unwrap(), Some(first.root()));
            monitor.install_signer(first).unwrap();
            assert_eq!(monitor.signer().unwrap().version(), 1);
            monitor.observe_rotation(2);
            assert!(monitor.signer().is_none());
            monitor.install(initial, monotonic.now());
            assert!(monitor.due_root().is_err());

            tokio::try_join!(
                monitor.wait_for_version(2),
                async { monitor.install(next, monotonic.now()); Ok(()) },
            ).unwrap();
            assert!(monitor.install_signer(PoolSigner::new(1, &[1; 32])).is_err());
            monitor.install_signer(second).unwrap();
            assert_eq!(monitor.signer().unwrap().version(), 2);
        });
    }
}
