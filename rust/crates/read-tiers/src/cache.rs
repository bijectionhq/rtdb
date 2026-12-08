//! Unified memory admission budget (Monitor Object) for buffer-pool reads (Pass L §3.3).
//!
//! `rtdb-read-tiers` holds no keys and no plaintext: a [`CacheLease`] is sealed-or-opened bytes
//! a reader holds, charged to the [`CacheBudget`] until it drops.

use std::{
    ops::Range,
    sync::{Arc, atomic::{AtomicU64, Ordering}},
};

use rtdb_blob::{
    error::{Error, Result},
    read_reservation::RetainedBytes,
};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_effects::Monotonic;

/// A retained byte slice from a buffer-pool read.
#[derive(Clone)]
pub struct CacheLease {
    allocation: Arc<RetainedBytes>,
    range: Range<usize>,
}

impl AsRef<[u8]> for CacheLease {
    fn as_ref(&self) -> &[u8] {
        self.as_slice()
    }
}

impl CacheLease {
    pub fn new(allocation: Arc<RetainedBytes>, range: Range<usize>) -> Self {
        Self { allocation, range }
    }

    pub fn as_slice(&self) -> &[u8] {
        &self.allocation.as_slice()[self.range.clone()]
    }

    pub fn is_partial_allocation(&self) -> bool {
        self.range.len() != self.allocation.len()
    }

    /// The slice retains the entire allocation and its byte reservation.
    pub fn slice(&self, range: Range<usize>) -> Result<Self> {
        if range.start > range.end || range.end > self.range.len() {
            return Err(Error::InvalidRange {
                key: "cache lease".into(),
                start: range.start as u64,
                end: range.end as u64,
                length: self.range.len() as u64,
            });
        }
        Ok(Self {
            allocation: self.allocation.clone(),
            range: self.range.start + range.start..self.range.start + range.end,
        })
    }
}

/// Monitor Object: the ONE memory admission ceiling shared by every buffer pool on a node (Pass L §2, §3.3, I01-49).
/// A pool keeps nothing it read: every charge is a read lease's, released when the lease drops.
pub struct CacheBudget {
    monotonic: Arc<dyn Monotonic>,
    memory: Arc<MemoryBudget>,
    pools: AtomicU64,
    /// Reads any pool on this budget sent to its store, upstream's `memory-cache-misses`.
    misses: AtomicU64,
    /// Record batches requested from any pool on this budget, upstream's `record-batch-requests`.
    record_batch_requests: AtomicU64,
}

impl CacheBudget {
    pub fn new(limit: usize, monotonic: Arc<dyn Monotonic>) -> Arc<Self> {
        Self::with_clock(MemoryBudget::new(limit), monotonic)
    }

    pub fn with_clock(memory: Arc<MemoryBudget>, monotonic: Arc<dyn Monotonic>) -> Arc<Self> {
        Arc::new(Self {
            monotonic,
            memory,
            pools: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            record_batch_requests: AtomicU64::new(0),
        })
    }

    pub fn monotonic(&self) -> &Arc<dyn Monotonic> {
        &self.monotonic
    }

    pub fn memory(&self) -> &Arc<MemoryBudget> {
        &self.memory
    }

    pub fn next_pool_id(&self) -> u64 {
        self.pools.fetch_add(1, Ordering::Relaxed)
    }

    pub fn retained_bytes(&self) -> usize {
        self.memory.used_bytes()
    }

    pub fn limit_bytes(&self) -> usize {
        self.memory.limit_bytes()
    }

    /// The reads, since the budget opened, that its pools could not serve from memory.
    pub fn misses(&self) -> u64 {
        self.misses.load(Ordering::Relaxed)
    }

    pub fn missed(&self) {
        self.misses.fetch_add(1, Ordering::Relaxed);
    }

    /// Record batches requested, since the budget opened, from any pool on this budget.
    pub fn record_batch_requests(&self) -> u64 {
        self.record_batch_requests.load(Ordering::Relaxed)
    }

    pub fn record_batch_requested(&self) {
        self.record_batch_requests.fetch_add(1, Ordering::Relaxed);
    }

    pub fn limit_error(&self, requested: usize) -> Error {
        Error::MemoryLimit {
            requested,
            limit: self.limit_bytes(),
            retained: self.retained_bytes(),
        }
    }

    /// Reserves `bytes` in `scope`, a scope of this budget's memory, refusing past its ceiling.
    pub fn reserve_in(&self, scope: &Arc<MemoryBudget>, bytes: usize) -> Result<Arc<MemoryReservation>> {
        scope.reserve(bytes).map_err(|_| self.limit_error(bytes))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_reservation_past_the_ceiling_is_refused_until_a_lease_drops() {
        let budget = CacheBudget::new(1024, rtdb_effects::system::monotonic());
        let held = budget.reserve_in(budget.memory(), 700).unwrap();
        assert!(matches!(budget.reserve_in(budget.memory(), 600), Err(Error::MemoryLimit { requested: 600, limit: 1024, retained: 700 })));
        assert!(matches!(budget.reserve_in(budget.memory(), 2048), Err(Error::MemoryLimit { requested: 2048, .. })));
        drop(held);
        assert_eq!(budget.retained_bytes(), 0);
        assert!(budget.reserve_in(budget.memory(), 600).is_ok());
    }
}
