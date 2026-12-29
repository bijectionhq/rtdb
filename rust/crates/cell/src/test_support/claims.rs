//! The nodes of a pool that keep the served claims of a reader, for tests.

use std::sync::{Arc, atomic::{AtomicBool, Ordering}};

use futures::future::BoxFuture;
use rtdb_served::claims::{ClaimKeeper, PoolClaims};
use rtdb_storage_encoding::coord::{DatabaseId, Lsn};
use rtdb_value::error::{Anomaly, Result};

/// The nodes of one pool. They keep every claim until a test has them refuse.
#[derive(Default)]
pub struct ClaimNodes {
    refusing: AtomicBool,
}

impl ClaimNodes {
    pub fn refuse(&self) { self.refusing.store(true, Ordering::SeqCst); }

    /// The keeper of a reader that asks these nodes.
    pub fn keeper(self: &Arc<Self>) -> ClaimKeeper { ClaimKeeper::Pool(self.clone()) }
}

impl PoolClaims for ClaimNodes {
    fn keep(&self, _: DatabaseId, _: Lsn) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            if self.refusing.load(Ordering::SeqCst) {
                return Err(Anomaly::from_code(rtdb_cell_registers::errors::SERVED_CLAIMS, "refused"));
            }
            Ok(())
        })
    }
}

/// The keeper of a reader whose claims are always kept.
pub fn kept() -> ClaimKeeper { Arc::<ClaimNodes>::default().keeper() }
