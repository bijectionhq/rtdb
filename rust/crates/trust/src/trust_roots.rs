use std::{sync::Arc, time::{Duration, Instant}};

use rtdb_budget::runtime::HostClock;
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, timestamp::Timestamp};
use rtdb_crypto::signed::Signed;
use tokio::sync::{Notify, watch};

use crate::capability::{Attestable, Attestation, Chain, PoolSigner, DUE_ROOT_ID, Root, RootSet, Target};

pub mod follower;

pub const ROOT_SET_REFRESH: Duration = Duration::from_secs(30);
const READ_TIMEOUT: Duration = Duration::from_secs(1);

enum Observation {
    Unobserved,
    Fresh { set: Arc<RootSet>, until: Instant, signer: Option<Arc<PoolSigner>> },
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
    clock: &'static dyn HostClock,
    observation: watch::Sender<Observation>,
    refresh_requested: Notify,
}

impl TrustRootFreshness {
    pub fn new(clock: &'static dyn HostClock) -> Self {
        Self { clock, observation: watch::Sender::new(Observation::Unobserved), refresh_requested: Notify::new() }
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

    pub fn install(&self, roots: RootSet, read_started: Instant) {
        let until = read_started + ROOT_SET_REFRESH;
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
        tokio::time::timeout(READ_TIMEOUT, self.wait_for_version(version))
            .await.map_err(|_| unavailable())??;
        Ok(Arc::clone(self))
    }

    pub async fn wait_for_version(&self, version: u64) -> Result<()> {
        self.observation.subscribe().wait_for(|observation| {
            matches!(observation, Observation::Fresh { set, until, .. }
                if set.version >= version && self.clock.steady_now() < *until)
        }).await.map(drop).map_err(|_| invalid_grant())
    }

    pub fn install_signer(&self, opened: PoolSigner) -> Result<()> {
        let root = opened.root();
        let installed = self.observation.send_if_modified(|observation| {
            let Observation::Fresh { set, until, signer } = observation else { return false; };
            if self.clock.steady_now() >= *until || set.roots.get(DUE_ROOT_ID) != Some(&root) {
                return false;
            }
            *signer = Some(Arc::new(opened));
            true
        });
        if installed { Ok(()) } else { Err(invalid_grant()) }
    }

    pub fn signer(&self) -> Option<Arc<PoolSigner>> {
        match &*self.observation.borrow() {
            Observation::Fresh { until, signer, .. } if self.clock.steady_now() < *until => signer.clone(),
            _ => None,
        }
    }

    fn snapshot(&self) -> Result<Arc<RootSet>> {
        match &*self.observation.borrow() {
            Observation::Fresh { set, until, .. } if self.clock.steady_now() < *until => Ok(Arc::clone(set)),
            _ => Err(invalid_grant()),
        }
    }

    pub fn issue_due(
        &self, cell: &str, pool: &str, database: [u8; 16], certificate: [u8; 32], now: Timestamp,
    ) -> Result<Chain> {
        self.signer().and_then(|signer| signer.issue(cell, pool, database, certificate, now))
            .ok_or_else(unavailable)
    }

    pub fn attest<S: Attestable>(&self, statement: S, now: Timestamp) -> Result<Signed<Attestation<S>>> {
        self.signer().and_then(|signer| signer.attest(statement, now)).ok_or_else(unavailable)
    }

    pub fn due_root(&self) -> Result<Option<Root>> {
        Ok(self.snapshot()?.roots.get(DUE_ROOT_ID).cloned())
    }

    pub fn admit(
        self: &Arc<Self>, chain: &Chain, target: Target<'_>, certificate: [u8; 32], now: Timestamp,
    ) -> Result<CapabilityAdmission> {
        let roots = self.snapshot()?;
        let root = roots.roots.get(&chain.root_id).ok_or_else(invalid_grant)?;
        let expires_at = chain.admit(root, target, certificate, now).ok_or_else(invalid_grant)?;
        let admitted = CapabilityAdmission {
            roots: self.clone(), id: chain.root_id.clone(), version: chain.root_version, expires_at,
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
    expires_at: Timestamp,
}

impl CapabilityAdmission {
    pub fn expires_at(&self) -> Timestamp {
        self.expires_at
    }

    pub fn check(&self, now: Timestamp) -> Result<()> {
        self.observed_roots(now).map(drop)
    }

    pub fn observed_roots(&self, now: Timestamp) -> Result<Arc<RootSet>> {
        if now >= self.expires_at { return Err(invalid_grant()); }
        let observed = self.roots.snapshot()?;
        if observed.roots.get(&self.id).is_none_or(|root| root.version != self.version) {
            return Err(invalid_grant());
        }
        Ok(observed)
    }
}

impl std::fmt::Debug for CapabilityAdmission {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CapabilityAdmission").field("version", &self.version).field("expires_at", &self.expires_at).finish()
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
    use std::{collections::BTreeMap, sync::Mutex, time::SystemTime};

    struct Time(Mutex<Instant>);
    impl HostClock for Time {
        fn runtime_now(&self) -> Instant { self.steady_now() }
        fn steady_now(&self) -> Instant { *self.0.lock().unwrap() }
        fn wall_now(&self) -> SystemTime { SystemTime::UNIX_EPOCH }
    }

    fn set(due: &PoolSigner, version: u64) -> RootSet {
        RootSet { version, roots: BTreeMap::from([("root".into(), due.root())]) }
    }

    fn cached() -> (&'static Time, Arc<TrustRootFreshness>, CapabilityAdmission) {
        let clock = Box::leak(Box::new(Time(Mutex::new(Instant::now()))));
        let cached = Arc::new(TrustRootFreshness::new(clock));
        cached.install(set(&PoolSigner::new(1, &[1; 32]), 1), clock.steady_now());
        let live = CapabilityAdmission { roots: cached.clone(), id: "root".into(), version: 1, expires_at: Timestamp(60_000_000) };
        (clock, cached, live)
    }

    #[test]
    fn observing_a_rotation_invalidates_already_admitted_grants_immediately() {
        let (clock, cached, live) = cached();
        assert!(live.check(Timestamp(1)).is_ok());
        cached.observe_rotation(2);
        assert!(live.check(Timestamp(1)).is_err());
        cached.install(set(&PoolSigner::new(2, &[2; 32]), 2), clock.steady_now());
        assert!(live.check(Timestamp(1)).is_err());
        cached.install(set(&PoolSigner::new(1, &[1; 32]), 1), clock.steady_now());
        assert_eq!(cached.version(), 2);
    }

    #[test]
    fn missing_the_feed_never_extends_trust_past_the_backstop() {
        let (clock, cached, live) = cached();
        let mut now = clock.0.lock().unwrap();
        *now += ROOT_SET_REFRESH - Duration::from_secs(1);
        drop(now);
        assert!(live.check(Timestamp(29_000_000)).is_ok());
        *clock.0.lock().unwrap() += Duration::from_secs(1);
        assert!(live.check(Timestamp(30_000_000)).is_err());
        cached.install(set(&PoolSigner::new(2, &[2; 32]), 2), clock.steady_now());
        assert!(live.check(Timestamp(30_000_000)).is_err());
    }

    #[test]
    fn observing_a_due_root_rotation_invalidates_previously_admitted_tickets() {
        let clock = Box::leak(Box::new(Time(Mutex::new(Instant::now()))));
        let roots = Arc::new(TrustRootFreshness::new(clock));
        let first = PoolSigner::new(1, &[1; 32]);
        let second = PoolSigner::new(2, &[2; 32]);
        let installed = RootSet::default().activate_signer(first.root()).unwrap();
        roots.install(installed.clone(), clock.steady_now());
        let (db, cert, now) = ([1; 16], [2; 32], Timestamp(1));
        let target = Target::Database(db, &[0]);
        let ticket = first.issue("cell", "pool", db, cert, now).unwrap();
        let admitted = roots.admit(&ticket, target, cert, now).unwrap();
        roots.observe_rotation(2);
        assert!(admitted.check(now).is_err());
        assert!(roots.admit(&ticket, target, cert, now).is_err());
        roots.install(installed.activate_signer(second.root()).unwrap(), clock.steady_now());
        assert!(admitted.check(now).is_err());
        assert!(roots.admit(&ticket, target, cert, now).is_err());
        assert!(roots.admit(&second.issue("cell", "pool", db, cert, now).unwrap(), target, cert, now).is_ok());
    }
    #[tokio::test]
    async fn rotation_withdraws_the_signer_and_wakes_waiters_only_for_fresh_roots() {
        let clock = Box::leak(Box::new(Time(Mutex::new(Instant::now()))));
        let monitor = TrustRootFreshness::new(clock);
        let first = PoolSigner::new(1, &[1; 32]);
        let second = PoolSigner::new(2, &[2; 32]);
        let initial = RootSet::default().activate_signer(first.root()).unwrap();
        let next = initial.activate_signer(second.root()).unwrap();
        monitor.install(initial.clone(), clock.steady_now());
        assert!(monitor.install_signer(PoolSigner::new(1, &[9; 32])).is_err());
        assert_eq!(monitor.due_root().unwrap(), Some(first.root()));
        monitor.install_signer(first).unwrap();
        assert_eq!(monitor.signer().unwrap().version(), 1);
        monitor.observe_rotation(2);
        assert!(monitor.signer().is_none());
        monitor.install(initial, clock.steady_now());
        assert!(monitor.due_root().is_err());

        tokio::try_join!(
            monitor.wait_for_version(2),
            async { monitor.install(next, clock.steady_now()); Ok(()) },
        ).unwrap();
        assert!(monitor.install_signer(PoolSigner::new(1, &[1; 32])).is_err());
        monitor.install_signer(second).unwrap();
        assert_eq!(monitor.signer().unwrap().version(), 2);
    }

}
