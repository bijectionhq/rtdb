use std::{collections::BTreeSet, sync::Arc, time::Duration};

use async_trait::async_trait;
use rtdb_storage::reclaim::key_ledger::{LeasedRoot, SessionLease};
use rtdb_types::{Result, Timestamp, kernel::KeyName};

use crate::Clock;

/// How long a reader's lease on a root lasts unless renewed.
pub const DEFAULT_ROOT_LEASE: Duration = Duration::from_secs(120);

/// Passive port: records a reading session's claim on the roots and keys it holds, so that collection and key
/// destruction leave them in place until the claim ends or expires.
#[async_trait]
pub trait RootLeases: Send + Sync {
    async fn lease(&self, session: [u8; 16], lease: SessionLease) -> Result<()>;
    async fn end(&self, session: [u8; 16]) -> Result<()>;
    /// Whether collection still walks from `root`; checked after leasing it, so that a root collected before the
    /// lease landed is refused rather than read.
    async fn registered(&self, root: &LeasedRoot) -> Result<bool>;
}

/// Passive guard over one session's lease: renews it at half its length until its last clone drops, then ends it.
/// Whatever outlives the read that took it — a moved-out snapshot, a result stream, a session capture — holds a clone.
#[derive(Clone)]
pub struct RootLease(Arc<Held>);

struct Held {
    session: [u8; 16],
    leases: Arc<dyn RootLeases>,
    renewal: tokio::task::JoinHandle<()>,
}

impl RootLease {
    pub async fn acquire(
        leases: Arc<dyn RootLeases>, length: Duration, roots: BTreeSet<LeasedRoot>, keys: BTreeSet<KeyName>,
    ) -> Result<Self> {
        let session = *uuid::Uuid::new_v4().as_bytes();
        let lease = move || SessionLease { expires: expiry(length), roots: roots.clone(), keys: keys.clone() };
        leases.lease(session, lease()).await?;
        let renewal = tokio::spawn({
            let leases = Arc::clone(&leases);
            async move {
                loop {
                    tokio::time::sleep(length / 2).await;
                    if let Err(error) = leases.lease(session, lease()).await {
                        tracing::warn!(code = %error.code, "A root lease could not be renewed");
                    }
                }
            }
        });
        Ok(Self(Arc::new(Held { session, leases, renewal })))
    }

    pub fn session(&self) -> [u8; 16] { self.0.session }
}

impl Drop for Held {
    fn drop(&mut self) {
        self.renewal.abort();
        let (leases, session) = (Arc::clone(&self.leases), self.session);
        // Without a runtime the lease is left to expire.
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                if let Err(error) = leases.end(session).await {
                    tracing::warn!(code = %error.code, "A root lease could not be ended; it lapses at its expiry");
                }
            });
        }
    }
}

fn expiry(length: Duration) -> Timestamp {
    let now = crate::SystemClock.now();
    Timestamp(now.0.saturating_add(i64::try_from(length.as_micros()).unwrap_or(i64::MAX)))
}
