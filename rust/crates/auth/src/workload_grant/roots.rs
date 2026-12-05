use std::{sync::{Arc, RwLock}, time::{Duration, Instant}};

use {rtdb_budget::runtime::HostClock, rtdb_identity::capability::{Chain, DUE_ROOT_ID, Root, RootSet, Target}, rtdb_value::{error::Result, timestamp::Timestamp}};

use super::invalid_grant;

pub const ROOT_SET_REFRESH: Duration = Duration::from_secs(30);

struct Observation {
    roots: Arc<RootSet>,
    required_version: u64,
    fresh_until: Option<Instant>,
}

pub struct CapabilityRoots {
    clock: &'static dyn HostClock,
    observation: RwLock<Observation>,
}

impl CapabilityRoots {
    pub fn new(clock: &'static dyn HostClock) -> Self {
        Self { clock, observation: RwLock::new(Observation {
            roots: Arc::new(RootSet::default()), required_version: 0, fresh_until: None,
        }) }
    }

    pub fn version(&self) -> u64 { self.observation.read().unwrap().roots.version }

    pub fn observe_rotation(&self, version: u64) {
        let mut state = self.observation.write().unwrap();
        state.required_version = state.required_version.max(version);
    }

    pub fn install(&self, roots: RootSet, read_started: Instant) {
        let mut state = self.observation.write().unwrap();
        if roots.version < state.roots.version || roots.version < state.required_version { return; }
        if roots.version == state.roots.version && roots != *state.roots {
            state.fresh_until = None;
            return;
        }
        state.roots = Arc::new(roots);
        state.fresh_until = Some(read_started + ROOT_SET_REFRESH);
    }

    fn snapshot(&self) -> Result<Arc<RootSet>> {
        let state = self.observation.read().unwrap();
        if state.roots.version < state.required_version
            || state.fresh_until.is_none_or(|expiry| self.clock.steady_now() >= expiry)
        {
            return Err(invalid_grant());
        }
        Ok(state.roots.clone())
    }

    pub fn due_root(&self) -> Result<Option<Root>> {
        Ok(self.snapshot()?.roots.get(DUE_ROOT_ID).cloned())
    }

    pub(super) fn admit(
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
    roots: Arc<CapabilityRoots>,
    id: String,
    version: u64,
    pub(super) expires_at: Timestamp,
}

impl CapabilityAdmission {
    pub fn check(&self, now: Timestamp) -> Result<()> {
        self.observed_roots(now).map(drop)
    }

    pub(super) fn observed_roots(&self, now: Timestamp) -> Result<Arc<RootSet>> {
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::{collections::BTreeMap, sync::Mutex, time::SystemTime};
    use rtdb_identity::capability::DueSigner;

    struct Time(Mutex<Instant>);
    impl HostClock for Time {
        fn runtime_now(&self) -> Instant { self.steady_now() }
        fn steady_now(&self) -> Instant { *self.0.lock().unwrap() }
        fn wall_now(&self) -> SystemTime { SystemTime::UNIX_EPOCH }
    }

    fn set(due: &DueSigner, version: u64) -> RootSet {
        RootSet { version, roots: BTreeMap::from([("root".into(), due.root())]) }
    }

    fn cached() -> (&'static Time, Arc<CapabilityRoots>, CapabilityAdmission) {
        let clock = Box::leak(Box::new(Time(Mutex::new(Instant::now()))));
        let cached = Arc::new(CapabilityRoots::new(clock));
        cached.install(set(&DueSigner::new(1, &[1; 32]), 1), clock.steady_now());
        let live = CapabilityAdmission { roots: cached.clone(), id: "root".into(), version: 1, expires_at: Timestamp(60_000_000) };
        (clock, cached, live)
    }

    #[test]
    fn observing_a_rotation_invalidates_already_admitted_grants_immediately() {
        let (clock, cached, live) = cached();
        assert!(live.check(Timestamp(1)).is_ok());
        cached.observe_rotation(2);
        assert!(live.check(Timestamp(1)).is_err());
        cached.install(set(&DueSigner::new(2, &[2; 32]), 2), clock.steady_now());
        assert!(live.check(Timestamp(1)).is_err());
        cached.install(set(&DueSigner::new(1, &[1; 32]), 1), clock.steady_now());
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
        cached.install(set(&DueSigner::new(2, &[2; 32]), 2), clock.steady_now());
        assert!(live.check(Timestamp(30_000_000)).is_err());
    }

    #[test]
    fn observing_a_due_root_rotation_invalidates_previously_admitted_tickets() {
        let clock = Box::leak(Box::new(Time(Mutex::new(Instant::now()))));
        let roots = Arc::new(CapabilityRoots::new(clock));
        let first = DueSigner::new(1, &[1; 32]);
        let second = DueSigner::new(2, &[2; 32]);
        let installed = RootSet::default().replace_due(first.root()).unwrap();
        roots.install(installed.clone(), clock.steady_now());
        let (db, cert, now) = ([1; 16], [2; 32], Timestamp(1));
        let target = Target::Database(db, &[0]);
        let ticket = first.issue("cell", "pool", db, cert, now).unwrap();
        let admitted = roots.admit(&ticket, target, cert, now).unwrap();
        roots.observe_rotation(2);
        assert!(admitted.check(now).is_err());
        assert!(roots.admit(&ticket, target, cert, now).is_err());
        roots.install(installed.replace_due(second.root()).unwrap(), clock.steady_now());
        assert!(admitted.check(now).is_err());
        assert!(roots.admit(&ticket, target, cert, now).is_err());
        assert!(roots.admit(&second.issue("cell", "pool", db, cert, now).unwrap(), target, cert, now).is_ok());
    }
}
