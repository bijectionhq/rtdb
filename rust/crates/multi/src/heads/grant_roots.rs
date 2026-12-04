use std::{sync::Arc, time::Duration};

use rtdb_session::auth::{CapabilityRoots, ROOT_SET_REFRESH};
use rtdb_store::directory::{Pool, Registers};
use rtdb_types::{Anomaly, AnomalyCategory, HostClock, Result, capability::Root};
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
}

impl RootFollower {
    pub(super) fn new(clock: &'static dyn HostClock, due: Option<Root>) -> Self {
        Self { cached: Arc::new(CapabilityRoots::new(clock, due)), clock, loading: Mutex::new(()), ready: Notify::new() }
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
}

impl NodeHeads {
    pub(crate) fn set_due_signer(&self, signer: rtdb_types::capability::DueSigner) {
        let _ = self.due_signer.set(signer);
    }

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
