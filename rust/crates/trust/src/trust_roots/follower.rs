use std::sync::Arc;

use rtdb_budget::runtime::HostClock;
use rtdb_value::error::Result;
use tokio_util::sync::CancellationToken;

use super::{READ_TIMEOUT, ROOT_SET_REFRESH, TrustRootFreshness};
use crate::capability::{RootRegisterRead, RootRotationFeed, SignerCustody};

pub struct TrustRootFollower<R, C> {
    cached: Arc<TrustRootFreshness>,
    clock: &'static dyn HostClock,
    read: R,
    custody: C,
}

impl<R: RootRegisterRead, C: SignerCustody> TrustRootFollower<R, C> {
    pub fn new(clock: &'static dyn HostClock, read: R, custody: C) -> Self {
        Self { cached: Arc::new(TrustRootFreshness::new(clock)), clock, read, custody }
    }

    pub fn freshness(&self) -> Arc<TrustRootFreshness> {
        Arc::clone(&self.cached)
    }

    async fn refresh(&self) -> Result<()> {
        let started = self.clock.steady_now();
        let roots = self.read.current().await?;
        self.cached.install(roots, started);
        Ok(())
    }

    async fn open_signer(&self) -> Result<()> {
        if self.cached.signer().is_some() {
            return Ok(());
        }
        let Some(root) = self.cached.due_root()? else { return Ok(()); };
        let signer = self.custody.open(root.version).await?;
        self.cached.install_signer(signer)
    }

    pub async fn follow(self, rotations: impl RootRotationFeed, cancellation: CancellationToken) {
        let mut backstop = tokio::time::interval(ROOT_SET_REFRESH / 2);
        let mut cursor = 0;
        loop {
            tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = self.cached.refresh_requested.notified() => (),
                _ = backstop.tick() => (),
            };
            let event = tokio::select! {
                _ = cancellation.cancelled() => return,
                event = tokio::time::timeout(READ_TIMEOUT, rotations.after(cursor)) => event,
            };
            let rotation = match event {
                Ok(Ok(rotation)) => rotation,
                Ok(Err(error)) => {
                    self.cached.mark_stale();
                    rtdb_observe::diagnostic_trace::record("trust_root_feed_failed", || serde_json::json!({"code": error.code}));
                    None
                }
                Err(_) => {
                    self.cached.mark_stale();
                    rtdb_observe::diagnostic_trace::record("trust_root_feed_failed", || serde_json::json!({"code": "timeout"}));
                    None
                }
            };
            if let Some((_, version)) = rotation {
                self.cached.observe_rotation(version);
            }
            let read = tokio::select! {
                _ = cancellation.cancelled() => return,
                read = tokio::time::timeout(READ_TIMEOUT, self.refresh()) => read,
            };
            match read {
                Ok(Ok(())) => {
                    if let Some((next, version)) = rotation.filter(|(_, version)| self.cached.version() >= *version) {
                        cursor = next;
                        rtdb_observe::diagnostic_trace::record("trust_root_rotation_observed", || serde_json::json!({"version": version}));
                    }
                    let open = tokio::select! {
                        _ = cancellation.cancelled() => return,
                        open = tokio::time::timeout(READ_TIMEOUT, self.open_signer()) => open,
                    };
                    match open {
                        Ok(Ok(())) => rtdb_observe::diagnostic_trace::record("trust_root_refresh", || serde_json::json!({"version": self.cached.version()})),
                        Ok(Err(error)) => rtdb_observe::diagnostic_trace::record("trust_root_signer_unavailable", || serde_json::json!({"code": error.code})),
                        Err(_) => rtdb_observe::diagnostic_trace::record("trust_root_signer_unavailable", || serde_json::json!({"code": "timeout"})),
                    }
                }
                Ok(Err(error)) => {
                    self.cached.mark_stale();
                    rtdb_observe::diagnostic_trace::record("trust_root_read_failed", || serde_json::json!({"code": error.code}));
                }
                Err(_) => {
                    self.cached.mark_stale();
                    rtdb_observe::diagnostic_trace::record("trust_root_read_failed", || serde_json::json!({"code": "timeout"}));
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::Mutex, time::{Instant, SystemTime}};

    use tokio::sync::Semaphore;

    use super::*;
    use crate::capability::{DUE_ROOT_ID, PoolSigner, RootSet, Target};
    use rtdb_value::timestamp::Timestamp;

    struct Clock;

    impl HostClock for Clock {
        fn runtime_now(&self) -> Instant { self.steady_now() }
        fn steady_now(&self) -> Instant { Instant::now() }
        fn wall_now(&self) -> SystemTime { SystemTime::UNIX_EPOCH }
    }

    struct Register(RootSet);

    impl RootRegisterRead for Register {
        async fn current(&self) -> Result<RootSet> { Ok(self.0.clone()) }
    }

    struct Rotations;

    impl RootRotationFeed for Rotations {
        async fn after(&self, _: u64) -> Result<Option<(u64, u64)>> { Ok(None) }
    }

    struct Custody {
        allow_open: Arc<Semaphore>,
        signer: Mutex<Option<PoolSigner>>,
    }

    impl SignerCustody for Custody {
        async fn stage(&self, _: u64) -> Result<PoolSigner> {
            panic!("the follower cannot stage a signer");
        }

        async fn open(&self, _: u64) -> Result<PoolSigner> {
            self.allow_open.acquire().await.unwrap().forget();
            Ok(self.signer.lock().unwrap().take().unwrap())
        }
    }

    #[tokio::test]
    async fn followers_publish_roots_before_custody_and_requests_sign_only_from_the_observation() {
        let signer = PoolSigner::new(1, &[1; 32]);
        let allow_open = Arc::new(Semaphore::new(0));
        let current = RootSet { version: 1, roots: [(DUE_ROOT_ID.into(), signer.root())].into() };
        let (database, certificate, now) = ([2; 16], [3; 32], Timestamp(1));
        let chain = signer.issue("cell", "pool", database, certificate, now).unwrap();
        let custody = Custody { allow_open: Arc::clone(&allow_open), signer: Mutex::new(Some(signer)) };
        let follower = TrustRootFollower::new(&Clock, Register(current), custody);
        let monitor = follower.freshness();
        let cancellation = CancellationToken::new();
        let task = tokio::spawn(follower.follow(Rotations, cancellation.clone()));

        monitor.for_version(1).await.unwrap();
        assert!(monitor.admit(&chain, Target::Database(database, &[0]), certificate, now).is_ok());
        assert!(monitor.issue_due("cell", "pool", database, certificate, now).is_err());
        allow_open.add_permits(1);
        tokio::time::timeout(READ_TIMEOUT, async {
            while monitor.signer().is_none() {
                tokio::task::yield_now().await;
            }
        }).await.unwrap();
        assert_eq!(monitor.issue_due("cell", "pool", database, certificate, now).unwrap(), chain);

        cancellation.cancel();
        task.await.unwrap();
    }
}
