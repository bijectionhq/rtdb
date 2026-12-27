use std::sync::Arc;

use logkeeper_effects::Monotonic;
use rtdb_value::error::Result;
use tokio_util::sync::CancellationToken;

use super::{CapabilityProofClock, READ_TIMEOUT, ROOT_SET_REFRESH, TrustRootFreshness};
use crate::capability::{RootRegisterRead, SignerCustody};
use crate::root_watch::{Backstop, RefreshEvent, backstop};

pub struct TrustRootFollower<R, C> {
    cached: Arc<TrustRootFreshness>,
    read: R,
    custody: C,
}

impl<R: RootRegisterRead, C: SignerCustody> TrustRootFollower<R, C> {
    pub fn new(monotonic: Arc<dyn Monotonic>, read: R, custody: C) -> Self {
        Self::with_proof_clock(Arc::new(CapabilityProofClock::new(monotonic)), read, custody)
    }

    pub fn with_proof_clock(clock: Arc<CapabilityProofClock>, read: R, custody: C) -> Self {
        let cached = Arc::new(TrustRootFreshness::with_proof_clock(clock));
        Self { cached, read, custody }
    }

    pub fn freshness(&self) -> Arc<TrustRootFreshness> {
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
        let step = ROOT_SET_REFRESH / 2;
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
    async fn refresh(&self, started: logkeeper_effects::Tick, cancellation: &CancellationToken) -> RefreshEvent {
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

    use logkeeper_effects::WallTime;

    use rtdb_effects::{deterministic::DeterministicEffects, deterministic::FaultPlan, deterministic::Seed};
    use rtdb_value::{timestamp::Timestamp};
    use rtdb_domain::{names::{CellName, PoolName}};
    use tokio::sync::Semaphore;

    use super::*;
    use crate::capability::{AccessTarget, LabelCoverage, PoolRoots, PoolSigner, RootSet, RootVersions};
    use crate::rights::Right;

    struct Register(PoolRoots);

    impl RootRegisterRead for Register {
        async fn current(&self) -> Result<PoolRoots> { Ok(self.0.clone()) }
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
        current: Mutex<PoolRoots>,
        reads: AtomicUsize,
        delay: Duration,
    }

    impl RootRegisterRead for Arc<DelayedRegister> {
        async fn current(&self) -> Result<PoolRoots> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            self.clock.sleep(self.delay).await;
            Ok(self.current.lock().unwrap().clone())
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

    fn roots(version: u64) -> PoolRoots {
        PoolRoots::new(
            CellName::try_from("cell".to_owned()).unwrap(),
            PoolName::try_from("pool".to_owned()).unwrap(),
            RootSet::genesis(),
            Some(PoolSigner::new(version, &[1; 32]).slot()),
        )
    }

    #[tokio::test(start_paused = true)]
    async fn one_register_read_publishes_the_cursor_and_custody_uses_the_remaining_budget() {
        let clock = rtdb_effects::system::monotonic();
        let registers = Arc::new(DelayedRegister {
            clock: Arc::clone(&clock), current: Mutex::new(roots(1)), reads: AtomicUsize::new(0),
            delay: Duration::from_millis(750),
        });
        let expired = Arc::new(Semaphore::new(0));
        let follower = TrustRootFollower::new(Arc::clone(&clock), Arc::clone(&registers), PendingCustody(Arc::clone(&expired)));
        let monitor = follower.freshness();
        let cancellation = CancellationToken::new();
        let started = clock.now();
        let task = tokio::spawn(follower.follow(cancellation.clone()));

        let first = RootVersions { cell: 0, signer: 1 };
        monitor.for_version(first).await.unwrap();
        assert_eq!(monitor.versions(), first);
        assert_eq!(registers.reads.load(Ordering::SeqCst), 1);
        assert!(monitor.signer().is_none());

        expired.acquire().await.unwrap().forget();
        assert!(clock.now() - started < READ_TIMEOUT + Duration::from_millis(100));
        assert!(monitor.observed().is_ok());

        *registers.current.lock().unwrap() = roots(2);
        let second = RootVersions { cell: 0, signer: 2 };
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
        let follower = TrustRootFollower::new(clock, Arc::clone(&registers), PendingCustody(Arc::new(Semaphore::new(0))));
        let monitor = follower.freshness();
        let cancellation = CancellationToken::new();
        let task = tokio::spawn(follower.follow(cancellation.clone()));

        assert!(monitor.for_version(RootVersions { cell: 0, signer: 1 }).await.is_err());
        assert_eq!(monitor.versions(), RootVersions::default());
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
            let current = PoolRoots::new(cell.clone(), pool.clone(), RootSet::genesis(), Some(signer.slot()));
            let (database, birth_key, subject_key, now) = ([2; 16], vec![0], [3; 32], WallTime::from_micros(1));
            let chain = signer.issue(&cell, &pool, database, birth_key.clone(), subject_key, Timestamp(now.as_micros())).unwrap();
            let custody = Custody { allow_open: Arc::clone(&allow_open), signer: Mutex::new(Some(signer)) };
            let follower = TrustRootFollower::new(Arc::clone(&monotonic), Register(current), custody);
            let monitor = follower.freshness();
            let cancellation = CancellationToken::new();
            let task = tokio::spawn(follower.follow(cancellation.clone()));

            monitor.for_version(RootVersions { cell: 0, signer: 1 }).await.unwrap();
            let admitted = monitor.admit(&chain, subject_key, now).unwrap();
            let target = AccessTarget::Database { id: database, birth_key: &birth_key, labels: &LabelCoverage::All };
            assert!(admitted.rights_on(target, now).unwrap().contains(Right::Read));
            assert!(monitor.issue_database_chain(&cell, &pool, database, birth_key.clone(), subject_key, now).is_err());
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
            assert_eq!(monitor.issue_database_chain(&cell, &pool, database, birth_key.clone(), subject_key, now).unwrap(), chain);
            let other_cell = CellName::try_from("elsewhere".to_owned()).unwrap();
            let other_pool = PoolName::try_from("elsewhere".to_owned()).unwrap();
            assert!(monitor.issue_database_chain(&other_cell, &pool, database, birth_key.clone(), subject_key, now).is_err());
            assert!(monitor.issue_database_chain(&cell, &other_pool, database, birth_key, subject_key, now).is_err());

            cancellation.cancel();
            task.await.unwrap();
        });
    }
}
