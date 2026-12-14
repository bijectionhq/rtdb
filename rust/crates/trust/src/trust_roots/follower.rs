use std::sync::Arc;

use rtdb_effects::Monotonic;
use rtdb_value::error::Result;
use tokio_util::sync::CancellationToken;

use super::{READ_TIMEOUT, ROOT_SET_REFRESH, TrustRootFreshness};
use crate::capability::{RootRegisterRead, RootRotationFeed, RootVersions, SignerCustody};

pub struct TrustRootFollower<R, C> {
    cached: Arc<TrustRootFreshness>,
    monotonic: Arc<dyn Monotonic>,
    read: R,
    custody: C,
}

impl<R: RootRegisterRead, C: SignerCustody> TrustRootFollower<R, C> {
    pub fn new(monotonic: Arc<dyn Monotonic>, read: R, custody: C) -> Self {
        Self { cached: Arc::new(TrustRootFreshness::new(Arc::clone(&monotonic))), monotonic, read, custody }
    }

    pub fn freshness(&self) -> Arc<TrustRootFreshness> {
        Arc::clone(&self.cached)
    }

    async fn refresh(&self) -> Result<()> {
        let started = self.monotonic.now();
        let roots = self.read.current().await?;
        self.cached.install(roots, started);
        Ok(())
    }

    async fn open_signer(&self) -> Result<()> {
        if self.cached.signer().is_some() {
            return Ok(());
        }
        let Some(slot) = self.cached.pool_signer_slot()? else { return Ok(()); };
        let signer = self.custody.open(slot.version()).await?;
        self.cached.install_signer(signer)
    }

    pub async fn follow(self, rotations: impl RootRotationFeed, cancellation: CancellationToken) {
        let step = ROOT_SET_REFRESH / 2;
        let mut next_backstop = self.monotonic.now();
        let mut cursor = RootVersions::default();
        loop {
            tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = self.cached.refresh_requested.notified() => (),
                _ = self.monotonic.sleep_until(next_backstop) => {
                    next_backstop = self.monotonic.now().saturating_add(step);
                }
            };
            let event = {
                let deadline = self.monotonic.now().saturating_add(READ_TIMEOUT);
                tokio::select! {
                    _ = cancellation.cancelled() => return,
                    event = rotations.after(cursor) => Ok(event),
                    _ = self.monotonic.sleep_until(deadline) => Err(()),
                }
            };
            let rotation = match event {
                Ok(Ok(rotation)) => rotation,
                Ok(Err(error)) => {
                    self.cached.mark_stale();
                    tracing::debug!(code = %error.code.name, "trust_root_feed_failed");
                    None
                }
                Err(()) => {
                    self.cached.mark_stale();
                    tracing::debug!(code = "timeout", "trust_root_feed_failed");
                    None
                }
            };
            if let Some(versions) = rotation {
                self.cached.observe_rotation(versions);
            }
            let read = {
                let deadline = self.monotonic.now().saturating_add(READ_TIMEOUT);
                tokio::select! {
                    _ = cancellation.cancelled() => return,
                    read = self.refresh() => Ok(read),
                    _ = self.monotonic.sleep_until(deadline) => Err(()),
                }
            };
            match read {
                Ok(Ok(())) => {
                    if let Some(versions) = rotation.filter(|versions| self.cached.versions().reach(*versions)) {
                        cursor = versions;
                        tracing::debug!(cell = versions.cell, signer = versions.signer, "trust_root_rotation_observed");
                    }
                    let open = {
                        let deadline = self.monotonic.now().saturating_add(READ_TIMEOUT);
                        tokio::select! {
                            _ = cancellation.cancelled() => return,
                            open = self.open_signer() => Ok(open),
                            _ = self.monotonic.sleep_until(deadline) => Err(()),
                        }
                    };
                    match open {
                        Ok(Ok(())) => tracing::debug!(cell = self.cached.versions().cell, "trust_root_refresh"),
                        Ok(Err(error)) => tracing::debug!(code = %error.code.name, "trust_root_signer_unavailable"),
                        Err(()) => tracing::debug!(code = "timeout", "trust_root_signer_unavailable"),
                    }
                }
                Ok(Err(error)) => {
                    self.cached.mark_stale();
                    tracing::debug!(code = %error.code.name, "trust_root_read_failed");
                }
                Err(()) => {
                    self.cached.mark_stale();
                    tracing::debug!(code = "timeout", "trust_root_read_failed");
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use rtdb_effects::{WallTime, deterministic::{DeterministicEffects, FaultPlan, Seed}};
    use rtdb_value::{names::{CellName, PoolName}, timestamp::Timestamp};
    use tokio::sync::Semaphore;

    use super::*;
    use crate::capability::{AccessTarget, LabelCoverage, PoolRoots, PoolSigner, RootSet};
    use crate::rights::Right;

    struct Register(PoolRoots);

    impl RootRegisterRead for Register {
        async fn current(&self) -> Result<PoolRoots> { Ok(self.0.clone()) }
    }

    struct Rotations;

    impl RootRotationFeed for Rotations {
        async fn after(&self, _: RootVersions) -> Result<Option<RootVersions>> { Ok(None) }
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
            let task = tokio::spawn(follower.follow(Rotations, cancellation.clone()));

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
