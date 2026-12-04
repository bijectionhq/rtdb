use std::{sync::Arc, time::Duration};

use rtdb_keys::storage::crypt::due_signing::DueSigningKeys;
use rtdb_session::auth::{CapabilityRoots, ROOT_SET_REFRESH};
use rtdb_store::directory::{Pool, Registers};
use rtdb_types::{Anomaly, AnomalyCategory, HostClock, Result, Timestamp, capability::{Chain, DueSigner}};
use tokio::sync::{Mutex, Notify};
use tokio_util::sync::CancellationToken;

use super::NodeHeads;

const READ_TIMEOUT: Duration = Duration::from_secs(1);

pub(super) fn unavailable() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/grant-roots", "Pool grant trust roots are unavailable")
}

pub(super) struct RootFollower {
    cached: Arc<CapabilityRoots>,
    clock: &'static dyn HostClock,
    loading: Mutex<()>,
    ready: Notify,
    due_keys: DueSigningKeys,
    signer: Mutex<Option<DueSigner>>,
}

impl RootFollower {
    pub(super) fn new(clock: &'static dyn HostClock, due_keys: DueSigningKeys) -> Self {
        Self { cached: Arc::new(CapabilityRoots::new(clock)), clock, loading: Mutex::new(()), ready: Notify::new(),
            due_keys, signer: Mutex::new(None) }
    }

    pub(super) fn version(&self) -> u64 { self.cached.version() }

    async fn refresh(&self, registers: &Registers, pool: &Pool, at_least: Option<u64>) -> Result<()> {
        let _loading = self.loading.lock().await;
        if at_least.is_some_and(|version| self.version() >= version) { return Ok(()); }
        let started = self.clock.steady_now();
        let roots = registers.grant_roots().current(pool).await?.map(|held| held.value).unwrap_or_default();
        self.cached.install(roots, started);
        Ok(())
    }

    pub(super) async fn for_version(&self, registers: &Registers, pool: &Pool, version: u64) -> Result<Arc<CapabilityRoots>> {
        if version > self.version() {
            tokio::time::timeout(READ_TIMEOUT, self.refresh(registers, pool, Some(version))).await.map_err(|_| unavailable())??;
        }
        Ok(self.cached.clone())
    }

    pub(super) async fn issue_due(
        &self, cell: &str, pool: &str, database: [u8; 16], certificate: [u8; 32], now: Timestamp,
    ) -> Result<Chain> {
        tokio::time::timeout(READ_TIMEOUT, async {
            let mut cached = self.signer.lock().await;
            let root = self.cached.due_root()?.ok_or_else(unavailable)?;
            if cached.as_ref().is_none_or(|signer| signer.version() != root.version) {
                let signer = self.due_keys.open(root.version).await.map_err(|_| unavailable())?;
                if signer.root() != root { return Err(unavailable()); }
                *cached = Some(signer);
            }
            if self.cached.due_root()?.as_ref() != Some(&root) { return Err(unavailable()); }
            cached.as_ref().and_then(|signer| signer.issue(cell, pool, database, certificate, now))
                .ok_or_else(unavailable)
        }).await.map_err(|_| unavailable())?
    }
}

impl NodeHeads {
    pub(crate) fn roots_rotated(&self, version: u64) {
        if let Some(watch) = self.pool_watch.get() {
            watch.roots.cached.observe_rotation(version);
            watch.roots.ready.notify_one();
        }
    }

    pub(crate) async fn follow_grant_roots(&self, cancellation: CancellationToken) {
        let Some(watch) = self.pool_watch.get() else { return };
        let pool = &watch.pool;
        let roots = &watch.roots;
        let Some(feed) = self.logs.pool_head_feed(pool) else { return };
        let Ok(log) = self.logs.of(pool) else { return };
        let mut backstop = tokio::time::interval(ROOT_SET_REFRESH / 2);
        let mut cursor = 0;
        loop {
            let from_backstop = tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = roots.ready.notified() => false,
                _ = backstop.tick() => true,
            };
            let event = tokio::time::timeout(READ_TIMEOUT, feed.roots_rotated_after(&log.scope.pool, cursor)).await;
            if let Ok(Ok(Some((next, version)))) = event {
                roots.cached.observe_rotation(version);
                let _ = tokio::time::timeout(READ_TIMEOUT, roots.refresh(&self.registers, pool, Some(version))).await;
                if roots.version() >= version { cursor = next; }
            } else if from_backstop {
                let _ = tokio::time::timeout(READ_TIMEOUT, roots.refresh(&self.registers, pool, None)).await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use keyhome::{Key32, MemoryKeyBucket, MemoryKms};
    use rtdb_types::capability::{RootSet, Target};

    fn pool_tls_key() -> rcgen::KeyPair {
        let key = rcgen::KeyPair::generate().unwrap();
        let cert = rcgen::CertificateParams::new(vec!["pool.example".into()]).unwrap().self_signed(&key).unwrap();
        crate::tls::pool_identity(cert.pem().as_bytes(), key.serialize_pem().as_bytes()).unwrap();
        key
    }

    #[tokio::test]
    async fn rotating_pool_tls_leaves_dedicated_due_tickets_valid_and_refuses_tls_signed_tickets() {
        let primary = Arc::new(MemoryKeyBucket::new("primary"));
        let replica = Arc::new(MemoryKeyBucket::new("replica"));
        let kms = Arc::new(MemoryKms::new(Key32::new([2; 32])));
        let home = || DueSigningKeys::new("domain", "cell", "pool", primary.clone(), replica.clone(), kms.clone()).unwrap();
        let root = home().stage(1).await.unwrap().root();
        let clock = crate::process_runtime::process_clock();
        let node = || {
            let follower = RootFollower::new(clock, home());
            follower.cached.install(RootSet::default().replace_due(root.clone()).unwrap(), clock.steady_now());
            follower
        };
        let (db, cert, now) = ([1; 16], [2; 32], Timestamp(1));
        let target = Target::Database(db, &[0]);
        let old_tls = pool_tls_key().serialize_der();
        let before = node();
        let ticket = before.issue_due("cell", "pool", db, cert, now).await.unwrap();

        let new_tls = pool_tls_key().serialize_der();
        assert_ne!(old_tls, new_tls);
        let after = node();
        let current = after.cached.due_root().unwrap().unwrap();
        assert!(ticket.admit(&current, target, cert, now).is_some());
        assert_eq!(after.issue_due("cell", "pool", db, cert, now).await.unwrap(), ticket);

        let prk = ring::hkdf::Salt::new(ring::hkdf::HKDF_SHA256, b"rtdb/due-ticket-key/v1").extract(&old_tls);
        let mut seed = zeroize::Zeroizing::new([0; 32]);
        prk.expand(&[b"cell/pool"], ring::hkdf::HKDF_SHA256).unwrap().fill(seed.as_mut()).unwrap();
        for version in [0, current.version] {
            let forged = DueSigner::new(version, &seed).issue("cell", "pool", db, cert, now).unwrap();
            assert!(forged.admit(&current, target, cert, now).is_none());
        }
    }
}
