//! The memory of a node, shared fairly by the databases that it has open.
//!
//! [`FairMemoryPool`] gives each open database a child of one root [`MemoryBudget`]. An equal share of the root is kept for each
//! of them, also while it holds nothing, and a database takes more only while the others could still have theirs. The last
//! handle of a database takes its share away. [`shares`] decides, and the root judges every reservation by its own limit too.

mod shares;

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use rtdb_value::coord::DatabaseId;

use crate::memory::{FairShareHook, MemoryBudget};
use shares::MemoryShares;

/// The shares of the open databases in one root [`MemoryBudget`].
#[derive(Debug)]
pub struct FairMemoryPool {
    root: Arc<MemoryBudget>,
    shares: Mutex<MemoryShares>,
}

impl FairMemoryPool {
    pub fn new(root: Arc<MemoryBudget>) -> Arc<Self> { Arc::new(Self { root, shares: Mutex::new(MemoryShares::new()) }) }

    fn shares(&self) -> MutexGuard<'_, MemoryShares> { self.shares.lock().unwrap_or_else(PoisonError::into_inner) }

    /// A budget for `database`, which has a share until the budget and all that was reserved from it are gone.
    pub fn tenant_budget(self: &Arc<Self>, database: DatabaseId) -> Arc<MemoryBudget> {
        self.shares().enter(database);
        self.root.scope_with_fair_hook(Arc::new(TenantFairHook { pool: Arc::clone(self), database }))
    }

    /// How many databases have a share.
    pub fn active_tenants(&self) -> usize { self.shares().databases() }

    /// The share of each open database.
    pub fn fair_share_bytes(&self) -> usize { self.shares().share(self.root.limit_bytes() as u64) as usize }
}

/// One handle of an open database. Its budget and each reservation from it hold this.
#[derive(Debug)]
struct TenantFairHook {
    pool: Arc<FairMemoryPool>,
    database: DatabaseId,
}

impl FairShareHook for TenantFairHook {
    fn admit(&self, bytes: usize) -> bool {
        let root = &self.pool.root;
        let mut shares = self.pool.shares();
        shares.take(self.database, bytes as u64, root.limit_bytes() as u64, root.used_bytes() as u64)
    }

    fn release(&self, bytes: usize) { self.pool.shares().give_back(self.database, bytes as u64); }

    fn available_bytes(&self) -> usize {
        let root = &self.pool.root;
        let shares = self.pool.shares();
        shares.available(self.database, root.limit_bytes() as u64, root.used_bytes() as u64) as usize
    }
}

impl Drop for TenantFairHook {
    fn drop(&mut self) { self.pool.shares().leave(self.database); }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn db(n: u64) -> DatabaseId { DatabaseId::from_log_number(u128::from(n)) }

    #[test]
    fn maximum_pool_limit_preserves_sibling_headroom() {
        let pool = FairMemoryPool::new(MemoryBudget::new(usize::MAX));
        let tenant = pool.tenant_budget(db(1));
        let sibling = pool.tenant_budget(db(2));
        let available = tenant.available_bytes();
        assert_eq!(available, usize::MAX - pool.fair_share_bytes());
        assert!(tenant.reserve(available + 1).is_err());
        let _burst = tenant.reserve(available).unwrap();
        let _floor = sibling.reserve(pool.fair_share_bytes()).unwrap();
        assert_eq!(tenant.available_bytes(), 0);
    }

    #[test]
    fn a_busy_database_cannot_take_the_share_of_another() {
        let root = MemoryBudget::new(1000);
        let pool = FairMemoryPool::new(Arc::clone(&root));
        let busy = pool.tenant_budget(db(1));
        let other = pool.tenant_budget(db(2));
        assert_eq!(pool.fair_share_bytes(), 500);
        let held: Vec<_> = (0..50).filter_map(|_| busy.reserve(100).ok()).collect();
        assert_eq!(busy.used_bytes(), 500);
        assert!(busy.reserve(1).is_err(), "the rest is the share of the other");
        let whole = other.reserve(500).expect("a database gets its share");
        assert_eq!((other.used_bytes(), root.used_bytes()), (500, 1000));
        drop((held, whole));
        assert_eq!(root.used_bytes(), 0);
    }

    #[test]
    fn a_database_that_is_alone_takes_everything_and_a_new_one_gets_what_is_freed() {
        let root = MemoryBudget::new(1000);
        let pool = FairMemoryPool::new(Arc::clone(&root));
        let first = pool.tenant_budget(db(1));
        assert_eq!(pool.fair_share_bytes(), 1000);
        let burst = first.reserve(950).expect("nobody else is open");

        let second = pool.tenant_budget(db(2));
        assert_eq!(pool.fair_share_bytes(), 500);
        assert!(first.reserve(10).is_err(), "it has more than its share now");
        let small = second.reserve(50).expect("the new one gets what is left");

        drop(second);
        assert_eq!(pool.active_tenants(), 2, "a reservation keeps the share");
        drop(small);
        assert_eq!(pool.active_tenants(), 1);
        let more = first.reserve(50).expect("it is alone again");
        assert_eq!(first.used_bytes(), 1000);

        drop((burst, more, first));
        assert_eq!((pool.active_tenants(), root.used_bytes()), (0, 0));
    }

    #[test]
    fn a_second_handle_gives_no_second_share() {
        let pool = FairMemoryPool::new(MemoryBudget::new(900));
        let handles = [pool.tenant_budget(db(1)), pool.tenant_budget(db(1))];
        let other = pool.tenant_budget(db(2));
        assert_eq!((pool.active_tenants(), pool.fair_share_bytes()), (2, 450));
        let _held = handles[0].reserve(450).unwrap();
        assert!(handles[1].reserve(1).is_err());
        drop((handles, other));
    }
}
