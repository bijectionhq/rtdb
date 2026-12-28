use std::sync::Arc;

use bijection_effects::Monotonic;
use rtdb_value::error::Result;
use tokio_util::sync::CancellationToken;

use rtdb_crypto::evidence::SignerCustody;
use rtdb_trust::policy::PolicyRead;

use super::{
    CredentialClock, READ_TIMEOUT, POLICY_REFRESH, PolicyCache,
    cache_step::{Backstop, RefreshEvent, backstop},
};

pub struct SignerWatch<R, C> {
    cached: Arc<PolicyCache>,
    read: R,
    custody: C,
}

impl<R: PolicyRead, C: SignerCustody> SignerWatch<R, C> {
    pub fn new(monotonic: Arc<dyn Monotonic>, read: R, custody: C) -> Self {
        Self::with_proof_clock(Arc::new(CredentialClock::new(monotonic)), read, custody)
    }

    pub fn with_proof_clock(clock: Arc<CredentialClock>, read: R, custody: C) -> Self {
        let cached = Arc::new(PolicyCache::with_proof_clock(clock));
        Self { cached, read, custody }
    }

    pub fn freshness(&self) -> Arc<PolicyCache> {
        Arc::clone(&self.cached)
    }

    async fn open_signer(&self) -> Result<()> {
        if self.cached.signer().is_some() {
            return Ok(());
        }
        let Some(slot) = self.cached.pool_signer_slot()? else { return Ok(()); };
        let signer = self.custody.open(slot.version()).await?;
        self.cached.install_signer(signer)
    }

    pub async fn follow(self, cancellation: CancellationToken) {
        let step = POLICY_REFRESH / 2;
        let mut next_backstop = self.cached.monotonic.now();
        loop {
            tokio::select! {
                biased;
                _ = cancellation.cancelled() => return,
                _ = self.cached.refresh_requested.notified() => (),
                _ = self.cached.monotonic.sleep_until(next_backstop) => (),
            }
            // A refresh request during custody opening starts a new register read immediately.
            loop {
                let started = self.cached.monotonic.now();
                let event = self.refresh(started, &cancellation).await;
                match backstop(event, step, READ_TIMEOUT) {
                    Backstop::FromStart(delay) => {
                        next_backstop = started.saturating_add(delay);
                        break;
                    }
                    Backstop::FromNow(delay) => {
                        next_backstop = self.cached.monotonic.now().saturating_add(delay);
                        break;
                    }
                    Backstop::Immediate => {}
                }
            }
        }
    }

    /// Refreshes the cached trust roots and attempts to open the pool signer.
    async fn refresh(&self, started: bijection_effects::Tick, cancellation: &CancellationToken) -> RefreshEvent {
        let deadline = started.saturating_add(READ_TIMEOUT);
        let read_started = rtdb_effects::HeldSince::now(&self.cached.monotonic);
        let roots = tokio::select! {
            biased;
            _ = cancellation.cancelled() => return RefreshEvent::Cancelled,
            read = self.read.current() => match read {
                Ok(roots) => roots,
                Err(error) => {
                    tracing::debug!(code = %error.code.name, "trust_root_read_failed");
                    return RefreshEvent::ReadFailed;
                }
            },
            _ = self.cached.monotonic.sleep_until(deadline) => {
                tracing::debug!(code = "timeout", "trust_root_read_failed");
                return RefreshEvent::ReadTimeout;
            }
        };
        // The installed snapshot's versions are the cursor, regardless of what prompted the read.
        self.cached.install(roots, read_started);
        tokio::select! {
            biased;
            _ = cancellation.cancelled() => RefreshEvent::Cancelled,
            _ = self.cached.refresh_requested.notified() => RefreshEvent::Requested,
            open = self.open_signer() => match open {
                Ok(()) => {
                    tracing::debug!(cell = self.cached.versions().cell, "trust_root_refresh");
                    RefreshEvent::SignerOpened
                }
                Err(error) => {
                    tracing::debug!(code = %error.code.name, "trust_root_signer_unavailable");
                    RefreshEvent::SignerFailed
                }
            },
            _ = self.cached.monotonic.sleep_until(deadline) => {
                tracing::debug!(code = "timeout", "trust_root_signer_unavailable");
                RefreshEvent::SignerTimeout
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{future::pending, sync::{Mutex, atomic::{AtomicUsize, Ordering}}, time::Duration};

    use rtdb_effects::{deterministic::DeterministicEffects, deterministic::FaultPlan, deterministic::Seed};
    use rtdb_domain::{names::{CellName, PoolName}};
    use tokio::sync::Semaphore;

    use super::*;
    use rtdb_crypto::evidence::PoolSigner;
    use rtdb_trust::policy::{PoolPolicy, CellPolicySnapshot, PolicyVersions};

    struct Register(PoolPolicy);

    impl PolicyRead for Register {
        async fn current(&self) -> Result<PoolPolicy> { Ok(self.0.clone()) }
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

    struct DelayedRegister {
        clock: Arc<dyn Monotonic>,
        current: Mutex<PoolPolicy>,
        reads: AtomicUsize,
        delay: Duration,
    }

    struct SharedRegister(Arc<DelayedRegister>);

    impl PolicyRead for SharedRegister {
        async fn current(&self) -> Result<PoolPolicy> {
            self.0.reads.fetch_add(1, Ordering::SeqCst);
            self.0.clock.sleep(self.0.delay).await;
            Ok(self.0.current.lock().unwrap().clone())
        }
    }

    struct PendingCustody(Arc<Semaphore>);

    impl SignerCustody for PendingCustody {
        async fn stage(&self, _: u64) -> Result<PoolSigner> {
            panic!("the follower cannot stage a signer");
        }

        async fn open(&self, _: u64) -> Result<PoolSigner> {
            struct Opening<'a>(&'a Semaphore);
            impl Drop for Opening<'_> {
                fn drop(&mut self) { self.0.add_permits(1); }
            }
            let _opening = Opening(&self.0);
            pending().await
        }
    }

    fn roots(version: u64) -> PoolPolicy {
        PoolPolicy::new(
            CellName::try_from("cell".to_owned()).unwrap(),
            PoolName::try_from("pool".to_owned()).unwrap(),
            CellPolicySnapshot::genesis(),
            Some(PoolSigner::new(version, &[1; 32]).slot()),
        )
    }

    #[tokio::test(start_paused = true)]
    async fn a_conflicting_slot_stales_the_policy_and_rotation_sets_a_floor() {
        let clock = rtdb_effects::system::monotonic();
        let cache = PolicyCache::new(Arc::clone(&clock));
        let install = |set| cache.install(set, rtdb_effects::HeldSince::now(&clock));
        let first = roots(1);
        install(first.clone());
        cache.install_signer(PoolSigner::new(1, &[1; 32])).unwrap();
        install(first.clone());
        assert!(cache.signer().is_some());
        install(PoolPolicy::new(
            first.cell().clone(), first.pool().clone(), CellPolicySnapshot::genesis(),
            Some(PoolSigner::new(1, &[2; 32]).slot()),
        ));
        assert!(cache.observed().is_err());
        assert!(cache.signer().is_none());
        cache.roots_rotated(PolicyVersions { cell: 0, signer: 2 });
        cache.mark_stale();
        install(first);
        assert!(cache.observed().is_err());
        install(roots(2));
        assert_eq!(cache.observed().unwrap().versions().signer, 2);
        assert!(cache.signer().is_none());
        assert!(cache.install_signer(PoolSigner::new(1, &[1; 32])).is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn one_register_read_publishes_the_cursor_and_custody_uses_the_remaining_budget() {
        let clock = rtdb_effects::system::monotonic();
        let registers = Arc::new(DelayedRegister {
            clock: Arc::clone(&clock), current: Mutex::new(roots(1)), reads: AtomicUsize::new(0),
            delay: Duration::from_millis(750),
        });
        let expired = Arc::new(Semaphore::new(0));
        let follower = SignerWatch::new(Arc::clone(&clock), SharedRegister(Arc::clone(&registers)), PendingCustody(Arc::clone(&expired)));
        let monitor = follower.freshness();
        let cancellation = CancellationToken::new();
        let started = clock.now();
        let task = tokio::spawn(follower.follow(cancellation.clone()));

        let first = PolicyVersions { cell: 0, signer: 1 };
        monitor.for_version(first).await.unwrap();
        assert_eq!(monitor.versions(), first);
        assert_eq!(registers.reads.load(Ordering::SeqCst), 1);
        assert!(monitor.signer().is_none());

        expired.acquire().await.unwrap().forget();
        assert!(clock.now() - started < READ_TIMEOUT + Duration::from_millis(100));
        assert!(monitor.observed().is_ok());

        *registers.current.lock().unwrap() = roots(2);
        let second = PolicyVersions { cell: 0, signer: 2 };
        monitor.for_version(second).await.unwrap();
        assert_eq!(monitor.versions(), second);
        assert_eq!(registers.reads.load(Ordering::SeqCst), 2);

        cancellation.cancel();
        task.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_register_read_past_the_deadline_cannot_publish_roots() {
        let clock = rtdb_effects::system::monotonic();
        let registers = Arc::new(DelayedRegister {
            clock: Arc::clone(&clock), current: Mutex::new(roots(1)), reads: AtomicUsize::new(0),
            delay: READ_TIMEOUT * 2,
        });
        let follower = SignerWatch::new(clock, SharedRegister(Arc::clone(&registers)), PendingCustody(Arc::new(Semaphore::new(0))));
        let monitor = follower.freshness();
        let cancellation = CancellationToken::new();
        let task = tokio::spawn(follower.follow(cancellation.clone()));

        assert!(monitor.for_version(PolicyVersions { cell: 0, signer: 1 }).await.is_err());
        assert_eq!(monitor.versions(), PolicyVersions::default());
        assert!(monitor.observed().is_err());
        assert_eq!(registers.reads.load(Ordering::SeqCst), 1);

        cancellation.cancel();
        task.await.unwrap();
    }

    #[test]
    fn followers_publish_roots_before_custody_and_requests_sign_only_from_the_observation() {
        let det = DeterministicEffects::new(Seed(10), FaultPlan::empty()).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        det.block_on(async move {
            let signer = PoolSigner::new(1, &[1; 32]);
            let allow_open = Arc::new(Semaphore::new(0));
            let cell = CellName::try_from("cell".to_owned()).unwrap();
            let pool = PoolName::try_from("pool".to_owned()).unwrap();
            let current = PoolPolicy::new(cell.clone(), pool.clone(), CellPolicySnapshot::genesis(), Some(signer.slot()));
            let custody = Custody { allow_open: Arc::clone(&allow_open), signer: Mutex::new(Some(signer)) };
            let follower = SignerWatch::new(Arc::clone(&monotonic), Register(current), custody);
            let monitor = follower.freshness();
            let cancellation = CancellationToken::new();
            let task = tokio::spawn(follower.follow(cancellation.clone()));

            monitor.for_version(PolicyVersions { cell: 0, signer: 1 }).await.unwrap();
            assert!(monitor.signer().is_none());
            allow_open.add_permits(1);
            let deadline = monotonic.now().saturating_add(READ_TIMEOUT);
            tokio::select! {
                biased;
                _ = async {
                    while monitor.signer().is_none() {
                        monotonic.yield_now().await;
                    }
                } => {}
                _ = monotonic.sleep_until(deadline) => panic!("timed out waiting for signer"),
            }
            assert_eq!(monitor.signer().unwrap().version(), 1);

            cancellation.cancel();
            task.await.unwrap();
        });
    }
}
