use std::{sync::Arc, time::Duration};

use super::{ROOT_SET_REFRESH, TrustRootFreshness};
use crate::capability::{Attestable, Attestation, Chain, PoolSigner, RootRegisterRead, RootRotationFeed, SignerCustody};
use rtdb_crypto::signed::Signed;
use {
    rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, timestamp::Timestamp},
    rtdb_budget::runtime::HostClock,
};
use tokio::sync::{Mutex, Notify};
use tokio_util::sync::CancellationToken;

const READ_TIMEOUT: Duration = Duration::from_secs(1);

pub fn unavailable() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/grant-roots", "Pool grant trust roots are unavailable")
}

pub struct TrustRootFollower<R, C> {
    cached: Arc<TrustRootFreshness>,
    clock: &'static dyn HostClock,
    loading: Mutex<()>,
    ready: Notify,
    read: R,
    custody: C,
}

impl<R: RootRegisterRead, C: SignerCustody> TrustRootFollower<R, C> {
    pub fn new(clock: &'static dyn HostClock, read: R, custody: C) -> Self {
        Self { cached: Arc::new(TrustRootFreshness::new(clock)), clock, loading: Mutex::new(()), ready: Notify::new(),
            read, custody }
    }

    pub fn version(&self) -> u64 { self.cached.version() }

    pub fn freshness(&self) -> &Arc<TrustRootFreshness> {
        &self.cached
    }

    async fn refresh(&self, at_least: Option<u64>) -> Result<()> {
        let _loading = self.loading.lock().await;
        if at_least.is_some_and(|version| self.version() >= version) { return Ok(()); }
        let started = self.clock.steady_now();
        let roots = self.read.current().await?;
        self.cached.install(roots, started);
        Ok(())
    }

    pub async fn for_version(&self, version: u64) -> Result<Arc<TrustRootFreshness>> {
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

    async fn open_signer(&self) -> Result<()> {
        if self.cached.signer().is_some() {
            return Ok(());
        }
        let Some(root) = self.cached.due_root()? else { return Ok(()); };
        let signer = self.custody.open(root.version).await?;
        self.cached.install_signer(signer)
    }

    async fn sign_due<T>(&self, sign: impl FnOnce(&PoolSigner) -> Option<T> + Send) -> Result<T> {
        if self.cached.signer().is_none() {
            tokio::time::timeout(READ_TIMEOUT, self.open_signer()).await.map_err(|_| unavailable())??;
        }
        self.cached.signer().as_deref().and_then(sign).ok_or_else(unavailable)
    }

    pub fn roots_rotated(&self, version: u64) {
        self.cached.observe_rotation(version);
        self.ready.notify_one();
    }

    pub async fn follow(&self, rotations: impl RootRotationFeed, cancellation: CancellationToken) {
        let mut backstop = tokio::time::interval(ROOT_SET_REFRESH / 2);
        let mut cursor = 0;
        loop {
            let from_backstop = tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = self.ready.notified() => false,
                _ = backstop.tick() => true,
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
            if rotation.is_some() || from_backstop {
                let read = tokio::select! {
                    _ = cancellation.cancelled() => return,
                    read = tokio::time::timeout(READ_TIMEOUT, self.refresh(None)) => read,
                };
                match read {
                    Ok(Ok(())) => {
                        if let Some((next, version)) = rotation.filter(|(_, version)| self.version() >= *version) {
                            cursor = next;
                            rtdb_observe::diagnostic_trace::record("trust_root_rotation_observed", || serde_json::json!({"version": version}));
                        }
                        let open = tokio::select! {
                            _ = cancellation.cancelled() => return,
                            open = tokio::time::timeout(READ_TIMEOUT, self.open_signer()) => open,
                        };
                        match open {
                            Ok(Ok(())) => rtdb_observe::diagnostic_trace::record("trust_root_refresh", || serde_json::json!({"version": self.version()})),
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
}
