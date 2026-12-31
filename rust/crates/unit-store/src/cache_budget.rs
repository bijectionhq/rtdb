//! Unified memory admission budget (Monitor Object) for buffer-pool reads (Pass L §3.3).
//!
//! A buffer pool's lease ([`crate::cache::CacheLease`]) is charged to the [`CacheBudget`] until it drops.

use std::any::{Any, TypeId};
use std::collections::BTreeMap;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

use rtdb_unit_contract::{error::{Error, Result}, key::ObjectKey};
use rtdb_blob::scoped::ScopedKey;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use bijection_effects::Monotonic;

use rtdb_read_tiers::cache_step::{Brought, Erases, keeps};

use crate::{decoded_cache::{DecodedBatchCache, DecodedCacheKey, DecodedCacheStats, PoolId}, decoded_page::{Decoded, DecodedPage}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod budget_step;

/// Monitor Object: the ONE memory admission ceiling shared by every buffer pool on a node (Pass L §2, §3.3, I01-49).
/// Every wire read lease and every resident decoded hot-batch entry is charged to this budget's [`MemoryBudget`].
pub struct CacheBudget {
    monotonic: Arc<dyn Monotonic>,
    memory: Arc<MemoryBudget>,
    decoded_batches: DecodedBatchCache<DecodedPage>,
    fills: parking_lot::RwLock<Erases>,
    pools: AtomicU64,
    /// Reads any pool on this budget sent to its store, upstream's `memory-cache-misses`.
    misses: AtomicU64,
    /// Record batches requested from any pool on this budget, upstream's `record-batch-requests`.
    record_batch_requests: AtomicU64,
    /// Actual persisted page decompressions / Arrow IPC decodes performed on cache misses.
    page_decodes: AtomicU64,
    /// Actual persisted index section decodes performed on cache misses.
    section_decodes: AtomicU64,
    /// Passive per-database memos cleared on decoded-cache reset or unit invalidation.
    memos: parking_lot::Mutex<BTreeMap<TypeId, Arc<dyn Any + Send + Sync>>>,
}

impl CacheBudget {
    pub fn new(limit: usize, monotonic: Arc<dyn Monotonic>) -> Arc<Self> {
        Self::with_clock(MemoryBudget::new(limit), monotonic)
    }

    pub fn with_clock(memory: Arc<MemoryBudget>, monotonic: Arc<dyn Monotonic>) -> Arc<Self> {
        let decoded_limit = budget_step::decoded_share(memory.limit_bytes());
        Self::with_decoded_cache_limit(memory, decoded_limit, monotonic)
    }

    pub fn with_decoded_cache_limit(
        memory: Arc<MemoryBudget>,
        decoded_limit: usize,
        monotonic: Arc<dyn Monotonic>,
    ) -> Arc<Self> {
        let decoded_batches = DecodedBatchCache::new(decoded_limit, Arc::clone(&memory));
        Arc::new(Self {
            monotonic,
            memory,
            decoded_batches,
            fills: parking_lot::RwLock::new(Erases::none()),
            pools: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            record_batch_requests: AtomicU64::new(0),
            page_decodes: AtomicU64::new(0),
            section_decodes: AtomicU64::new(0),
            memos: parking_lot::Mutex::new(BTreeMap::new()),
        })
    }

    pub fn monotonic(&self) -> &Arc<dyn Monotonic> {
        &self.monotonic
    }

    pub fn memory(&self) -> &Arc<MemoryBudget> {
        &self.memory
    }

    pub fn next_pool_id(&self) -> PoolId {
        PoolId(self.pools.fetch_add(1, Ordering::Relaxed))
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

    /// Number of cold page decompressions / Arrow IPC decodes executed on decoded-cache misses.
    pub fn page_decodes(&self) -> u64 {
        self.page_decodes.load(Ordering::Relaxed)
    }

    pub fn record_page_decode(&self) {
        self.page_decodes.fetch_add(1, Ordering::Relaxed);
    }

    /// Number of cold persisted index section decodes executed on decoded-cache misses.
    pub fn section_decodes(&self) -> u64 {
        self.section_decodes.load(Ordering::Relaxed)
    }

    pub fn record_section_decode(&self) {
        self.section_decodes.fetch_add(1, Ordering::Relaxed);
    }

    pub fn decoded_cache(&self) -> &DecodedBatchCache<DecodedPage> {
        &self.decoded_batches
    }

    pub fn decoded_cache_stats(&self) -> DecodedCacheStats {
        self.decoded_batches.stats()
    }

    /// Looks up a typed immutable decoded page in the sharded hot-batch cache in O(1).
    pub fn get_decoded<T: Decoded>(
        &self,
        unit: ScopedKey<PoolId, ObjectKey>,
        page: usize,
        projection_fingerprint: u64,
        accepts: impl FnOnce(&T) -> bool,
    ) -> Option<Arc<T>> {
        self.get_decoded_held(unit, page, projection_fingerprint, accepts).map(|(value, _)| value)
    }

    /// As [`Self::get_decoded`], with the reservation that funds the entry.
    /// A reader that does not charge the whole value to its own budget holds this for as long as it holds the value.
    pub fn get_decoded_held<T: Decoded>(
        &self,
        unit: ScopedKey<PoolId, ObjectKey>,
        page: usize,
        projection_fingerprint: u64,
        accepts: impl FnOnce(&T) -> bool,
    ) -> Option<(Arc<T>, Arc<MemoryReservation>)> {
        if rtdb_buggify::buggify!("cache.decoded.bypass_hit", 120_000) {
            return None;
        }
        let key = DecodedCacheKey::new(unit, page, projection_fingerprint);
        let (value, reservation) = self.decoded_batches
            .get_if(&key, |value| T::of(value).is_some_and(|value| accepts(value)))?;
        Some((Arc::clone(T::of(&value)?), reservation))
    }

    /// Inserts a typed immutable decoded page into the sharded hot-batch cache under [`MemoryBudget`].
    pub fn insert_decoded<T: Decoded>(
        &self,
        unit: ScopedKey<PoolId, ObjectKey>,
        page: usize,
        projection_fingerprint: u64,
        value: Arc<T>,
        size_bytes: usize,
    ) -> bool {
        if rtdb_buggify::buggify!("cache.decoded.skip_insert", 120_000) {
            return false;
        }
        self.insert_decoded_held(unit, page, projection_fingerprint, value, size_bytes).is_some()
    }

    /// As [`Self::insert_decoded`], answering with the entry's reservation, or `None` where it was not cached.
    pub fn insert_decoded_held<T: Decoded>(
        &self,
        unit: ScopedKey<PoolId, ObjectKey>,
        page: usize,
        projection_fingerprint: u64,
        value: Arc<T>,
        size_bytes: usize,
    ) -> Option<Arc<MemoryReservation>> {
        let key = DecodedCacheKey::new(unit, page, projection_fingerprint);
        self.decoded_batches.insert_held(key, value.into_page(), size_bytes)
    }

    pub fn fill_generation(&self) -> u64 { self.fills.read().count() }

    /// Serialize only publication with invalidation. Never hold the guard across I/O.
    /// `live` says whether the lease of what `publish` keeps still runs.
    pub fn publish_if_current(&self, generation: u64, live: impl FnOnce() -> bool, publish: impl FnOnce()) {
        let current = self.fills.read();
        // The decoded cache itself replaces what it holds under a key.
        if keeps(Brought { live: live(), unrevoked: current.count() == generation, vacant: true }) { publish(); }
    }

    /// Returns the passive memo of type `T` scoped to this database's cache budget.
    pub fn memo<T: Any + Send + Sync>(&self, create: impl FnOnce() -> T) -> Arc<T> {
        let mut memos = self.memos.lock();
        if let Some(existing) = memos.get(&TypeId::of::<T>())
            && let Ok(typed) = Arc::clone(existing).downcast::<T>()
        {
            return typed;
        }
        let created = Arc::new(create());
        memos.insert(TypeId::of::<T>(), Arc::clone(&created) as Arc<dyn Any + Send + Sync>);
        created
    }

    /// Immediately purges every cached decoded page belonging to `unit`, of every pool, and releases its memory credit.
    pub fn invalidate_decoded_unit(&self, unit: &ObjectKey) -> usize {
        let mut erases = self.fills.write();
        erases.another();
        self.memos.lock().clear();
        self.decoded_batches.invalidate_unit(unit)
    }

    /// Drops every resident decoded page in the hot-batch cache and releases its memory credit.
    pub fn clear_decoded_cache(&self) -> usize {
        let mut erases = self.fills.write();
        erases.another();
        self.memos.lock().clear();
        self.decoded_batches.clear()
    }

    pub fn limit_error(&self, requested: usize) -> Error {
        Error::MemoryLimit {
            requested,
            limit: self.limit_bytes(),
            retained: self.retained_bytes(),
        }
    }

    /// Reserves `bytes` in `scope`, a scope of this budget's memory, shedding decoded-cache LRU entries
    /// under pressure before refusing past its ceiling.
    pub fn reserve_in(&self, scope: &Arc<MemoryBudget>, bytes: usize) -> Result<Arc<MemoryReservation>> {
        if let Ok(reservation) = scope.reserve(bytes) {
            return Ok(reservation);
        }
        if budget_step::tries_again(self.decoded_batches.evict_for_pressure(bytes))
            && let Ok(reservation) = scope.reserve(bytes)
        {
            return Ok(reservation);
        }
        Err(self.limit_error(bytes))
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

    #[test]
    fn a_full_scope_leaves_the_rest_of_the_cache_budget_for_a_sibling() {
        let cache = CacheBudget::new(1024, rtdb_effects::system::monotonic());
        let first = cache.memory().scope_with_limit(640);
        let second = cache.memory().scope_with_limit(640);
        let held = cache.reserve_in(&first, 640).unwrap();
        assert!(matches!(cache.reserve_in(&first, 1), Err(Error::MemoryLimit { requested: 1, .. })));
        let reader = cache.reserve_in(&second, 384).unwrap();
        assert!(matches!(cache.reserve_in(&second, 1), Err(Error::MemoryLimit { retained: 1024, .. })));
        assert_eq!((first.used_bytes(), second.used_bytes()), (640, 384));
        drop(held);
        let more = cache.reserve_in(&second, 256).unwrap();
        assert_eq!((first.used_bytes(), second.used_bytes(), cache.retained_bytes()), (0, 640, 640));
        drop((reader, more));
        assert_eq!(cache.retained_bytes(), 0);
    }

    #[test]
    fn reserve_in_sheds_decoded_cache_entries_under_pressure_and_invalidate_releases_credit() {
        let budget = CacheBudget::new(1024, rtdb_effects::system::monotonic());
        let key = ObjectKey::new("unit/hot").unwrap();
        let hot = ScopedKey::new(budget.next_pool_id(), key.clone());
        assert!(budget.insert_decoded(hot.clone(), 0, 1, Arc::new(vec![1u8; 400]), 400));
        assert_eq!(budget.retained_bytes(), 400);
        assert_eq!(budget.decoded_cache_stats().resident_bytes, 400);

        // Requesting 800 bytes sheds the 400-byte decoded entry so the wire read succeeds.
        let lease = budget.reserve_in(budget.memory(), 800).unwrap();
        assert_eq!(budget.decoded_cache_stats().resident_bytes, 0);
        assert_eq!(budget.decoded_cache_stats().evictions, 1);
        drop(lease);
        assert_eq!(budget.retained_bytes(), 0);

        // Re-populate and verify cryptographic unit invalidation drops credit immediately.
        assert!(budget.insert_decoded(hot.clone(), 0, 1, Arc::new(vec![2u8; 300]), 300));
        assert_eq!(budget.retained_bytes(), 300);
        assert_eq!(budget.invalidate_decoded_unit(&key), 1);
        assert_eq!(budget.retained_bytes(), 0);
        assert_eq!(budget.decoded_cache_stats().erasure_invalidations, 1);
    }

    #[test]
    fn a_held_entry_keeps_its_credit_through_eviction_and_invalidation_until_its_reader_drops() {
        let budget = CacheBudget::new(1024, rtdb_effects::system::monotonic());
        let key = ObjectKey::new("unit/hot").unwrap();
        let hot = ScopedKey::new(budget.next_pool_id(), key.clone());
        let inserted = budget.insert_decoded_held(hot.clone(), 0, 1, Arc::new(vec![1u8; 400]), 400).unwrap();
        drop(inserted);
        let (value, held) = budget.get_decoded_held::<Vec<u8>>(hot.clone(), 0, 1, |_| true).unwrap();

        // Pressure sheds the entry, but its storage is still in use, so the read past the ceiling is refused.
        assert!(budget.reserve_in(budget.memory(), 800).is_err());
        assert_eq!(budget.decoded_cache_stats().entry_count, 0);
        assert_eq!(budget.retained_bytes(), 400);
        drop((value, held));
        assert_eq!(budget.retained_bytes(), 0);
        assert!(budget.reserve_in(budget.memory(), 800).is_ok());

        let (value, held) = {
            let value = Arc::new(vec![2u8; 300]);
            let held = budget.insert_decoded_held(hot.clone(), 0, 1, Arc::clone(&value), 300).unwrap();
            (value, held)
        };
        assert_eq!(budget.invalidate_decoded_unit(&key), 1);
        assert!(budget.get_decoded::<Vec<u8>>(hot.clone(), 0, 1, |_| true).is_none(), "no new reader finds an invalidated entry");
        assert_eq!(budget.retained_bytes(), 300);
        drop((value, held));
        assert_eq!(budget.retained_bytes(), 0);
    }
}
