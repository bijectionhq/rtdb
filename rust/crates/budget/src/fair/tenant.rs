//! The handle by which a budget holds its share of the pool.

use std::sync::Arc;

use rtdb_storage_encoding::coord::DatabaseId;

use super::{FairMemoryPool, share_step};

/// One handle of an open database. Its budget holds it, and with the budget each reservation.
#[derive(Debug)]
pub struct TenantShare {
    pool: Arc<FairMemoryPool>,
    database: DatabaseId,
}

impl TenantShare {
    /// Opens `database` in `pool`. The share ends when the last handle goes.
    pub(super) fn of(pool: &Arc<FairMemoryPool>, database: DatabaseId) -> Self {
        pool.shares().enter(database);
        Self { pool: Arc::clone(pool), database }
    }

    /// Whether the pool grants `bytes` more. It counts them then.
    pub(crate) fn admit(&self, bytes: usize) -> bool {
        let root = &self.pool.root;
        let mut shares = self.pool.shares();
        share_step::grant(&mut shares, self.database, bytes, root.limit_bytes(), root.used_bytes())
    }

    /// Gives back `bytes` that [`Self::admit`] counted.
    pub(crate) fn release(&self, bytes: usize) { share_step::give_back(&mut self.pool.shares(), self.database, bytes); }

    pub(crate) fn available_bytes(&self) -> usize {
        let root = &self.pool.root;
        let shares = self.pool.shares();
        share_step::available(&shares, self.database, root.limit_bytes(), root.used_bytes())
    }
}

impl Drop for TenantShare {
    fn drop(&mut self) { self.pool.shares().leave(self.database); }
}
