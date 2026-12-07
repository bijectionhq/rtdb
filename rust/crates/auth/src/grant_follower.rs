use std::{sync::Arc, time::Duration};

use super::{CapabilityRoots, ROOT_SET_REFRESH, VerifiedWorkloadGrant};
use {
    rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, timestamp::Timestamp},
    rtdb_budget::runtime::HostClock,
    rtdb_identity::{capability::{Attestable, Attestation, Chain, DueSigner, GrantRootRotations, GrantRootSource, RootSet}, signed::Signed},
};
use tokio::sync::{Mutex, Notify};
use tokio_util::sync::CancellationToken;

const READ_TIMEOUT: Duration = Duration::from_secs(1);

pub fn unavailable() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/grant-roots", "Pool grant trust roots are unavailable")
}

pub struct RootFollower<S> {
    cached: Arc<CapabilityRoots>,
    clock: &'static dyn HostClock,
    loading: Mutex<()>,
    ready: Notify,
    source: S,
    signer: Mutex<Option<DueSigner>>,
}

impl<S: GrantRootSource> RootFollower<S> {
    pub fn new(clock: &'static dyn HostClock, source: S) -> Self {
        Self { cached: Arc::new(CapabilityRoots::new(clock)), clock, loading: Mutex::new(()), ready: Notify::new(),
            source, signer: Mutex::new(None) }
    }

    pub fn version(&self) -> u64 { self.cached.version() }

    pub fn read_grant_roots(&self, grant: &VerifiedWorkloadGrant, cell: &str, pool: &str, now: Timestamp) -> Result<Arc<RootSet>> {
        grant.read_grant_roots(&self.cached, cell, pool, now)
    }

    async fn refresh(&self, at_least: Option<u64>) -> Result<()> {
        let _loading = self.loading.lock().await;
        if at_least.is_some_and(|version| self.version() >= version) { return Ok(()); }
        let started = self.clock.steady_now();
        let roots = self.source.current().await?;
        self.cached.install(roots, started);
        Ok(())
    }

    pub async fn for_version(&self, version: u64) -> Result<Arc<CapabilityRoots>> {
        if version > self.version() {
            tokio::time::timeout(READ_TIMEOUT, self.refresh(Some(version))).await.map_err(|_| unavailable())??;
        }
        Ok(self.cached.clone())
    }

    pub async fn issue_due(
        &self, cell: &str, pool: &str, database: [u8; 16], certificate: [u8; 32], now: Timestamp,
    ) -> Result<Chain> {
        self.sign_due(|signer| signer.issue(cell, pool, database, certificate, now)).await
    }

    pub async fn attest<S: Attestable + Send>(&self, statement: S, now: Timestamp) -> Result<Signed<Attestation<S>>> {
        if self.version() == 0 {
            tokio::time::timeout(READ_TIMEOUT, self.refresh(Some(1))).await.map_err(|_| unavailable())??;
        }
        self.sign_due(|signer| signer.attest(statement, now)).await
    }

    async fn sign_due<T>(&self, sign: impl FnOnce(&DueSigner) -> Option<T> + Send) -> Result<T> {
        tokio::time::timeout(READ_TIMEOUT, async {
            let mut cached = self.signer.lock().await;
            let root = self.cached.due_root()?.ok_or_else(unavailable)?;
            if cached.as_ref().is_none_or(|signer| signer.version() != root.version) {
                let signer = self.source.signer(root.version).await.map_err(|_| unavailable())?;
                if signer.root() != root { return Err(unavailable()); }
                *cached = Some(signer);
            }
            if self.cached.due_root()?.as_ref() != Some(&root) { return Err(unavailable()); }
            cached.as_ref().and_then(sign).ok_or_else(unavailable)
        }).await.map_err(|_| unavailable())?
    }

    pub fn roots_rotated(&self, version: u64) {
        self.cached.observe_rotation(version);
        self.ready.notify_one();
    }

    pub async fn follow(&self, rotations: impl GrantRootRotations, cancellation: CancellationToken) {
        let mut backstop = tokio::time::interval(ROOT_SET_REFRESH / 2);
        let mut cursor = 0;
        loop {
            let from_backstop = tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = self.ready.notified() => false,
                _ = backstop.tick() => true,
            };
            let event = tokio::time::timeout(READ_TIMEOUT, rotations.after(cursor)).await;
            if let Ok(Ok(Some((next, version)))) = event {
                self.cached.observe_rotation(version);
                let _ = tokio::time::timeout(READ_TIMEOUT, self.refresh(Some(version))).await;
                if self.version() >= version { cursor = next; }
            } else if from_backstop {
                let _ = tokio::time::timeout(READ_TIMEOUT, self.refresh(None)).await;
            }
        }
    }
}
