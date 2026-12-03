//! A scratch residence's lease on the root it installed, so collection and key destruction leave that root's
//! objects and keys in place while the scratch reads them.

use std::{sync::Arc, time::Duration};

use rtdb_storage::reclaim::key_ledger::{LeaseLedger, LeasedRoot, SessionLease};
use rtdb_types::{Result, Timestamp, kernel::KeyName};
use uuid::Uuid;

const LEASE: Duration = Duration::from_secs(60);

/// Passive guard: renews its session's lease at a third of its length until dropped, then ends it.
pub(crate) struct ScratchLease {
    session: [u8; 16],
    ledger: Arc<LeaseLedger>,
    renewal: tokio::task::JoinHandle<()>,
}

impl ScratchLease {
    pub(crate) async fn take(
        ledger: Arc<LeaseLedger>, clock: Arc<dyn Fn() -> Timestamp + Send + Sync>, root: LeasedRoot, keys: Vec<KeyName>,
    ) -> Result<Self> {
        let session = *Uuid::new_v4().as_bytes();
        let lease = move || SessionLease {
            expires: Timestamp(clock().0.saturating_add(i64::try_from(LEASE.as_micros()).unwrap_or(i64::MAX))),
            roots: [root].into(),
            keys: keys.iter().copied().collect(),
        };
        ledger.lease(session, lease()).await?;
        let renewal = tokio::spawn({
            let ledger = Arc::clone(&ledger);
            async move {
                loop {
                    tokio::time::sleep(LEASE / 3).await;
                    if let Err(error) = ledger.lease(session, lease()).await {
                        tracing::warn!(code = %error.code, "A scratch residence's root lease could not be renewed");
                    }
                }
            }
        });
        Ok(Self { session, ledger, renewal })
    }
}

impl Drop for ScratchLease {
    fn drop(&mut self) {
        self.renewal.abort();
        let (ledger, session) = (Arc::clone(&self.ledger), self.session);
        // Without a runtime the lease is left to expire.
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                if let Err(error) = ledger.end_lease(session).await {
                    tracing::warn!(code = %error.code, "A scratch residence's root lease could not be ended; it lapses at its expiry");
                }
            });
        }
    }
}
