//! Sharded O(1) bounded-LRU decoded hot-batch cache accounted strictly under [`MemoryBudget`].
//!
//! Passive Object: completes synchronously on the caller's task under per-shard lock striping
//! (`16` shards) with no background tasks or channels.
//!
//! Cryptographic erasure invariant: each shard maintains a secondary `unit -> keys` index so
//! [`DecodedBatchCache::invalidate_unit`] immediately purges every cached decoded page belonging
//! to an erased unit across all projections and releases its [`MemoryBudget`] credit.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
};

use parking_lot::Mutex;
use rtdb_blob::ScopedKey;
use rtdb_unit_contract::key::ObjectKey;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod decoded_cache_step;

/// Number of lock-striped LRU shards in [`DecodedBatchCache`].
pub const DECODED_CACHE_SHARDS: usize = 16;

/// One buffer pool of a [`crate::cache_budget::CacheBudget`], which alone makes these.
///
/// The budget's decoded cache is shared by every pool on a node, and it holds what a pool had to open a keyring for. A hit
/// opens nothing, so an entry is known only under the pool that filled it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PoolId(pub(crate) u64);

/// Composite lookup key for a decoded persisted page.
///
/// Includes the projection fingerprint so projected and full decoded pages never collide.
///
/// A unit without its pool names no entry:
///
/// ```compile_fail,E0308
/// use rtdb_unit_contract::ObjectKey;
/// use rtdb_unit_store::decoded_cache::DecodedCacheKey;
/// DecodedCacheKey::new(ObjectKey::new("~objects/a/1").unwrap(), 0, 0);
/// ```
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DecodedCacheKey {
    pub unit: ScopedKey<PoolId, ObjectKey>,
    pub page: usize,
    pub projection_fingerprint: u64,
}

impl DecodedCacheKey {
    pub fn new(unit: ScopedKey<PoolId, ObjectKey>, page: usize, projection_fingerprint: u64) -> Self {
        Self {
            unit,
            page,
            projection_fingerprint,
        }
    }

    fn shard_index(&self) -> usize {
        // FNV-1a 64-bit over (unit, page, projection_fingerprint), whatever the pool, with SplitMix64 finalizer
        // so sequential page indices of the same hot unit distribute evenly across all 16 shards.
        let mut h: u64 = 0xcbf2_9ce4_8422_2325;
        for &b in self.unit.key().as_str().as_bytes() {
            h ^= u64::from(b);
            h = h.wrapping_mul(0x0000_0100_0000_01b3);
        }
        for b in (self.page as u64).to_le_bytes() {
            h ^= u64::from(b);
            h = h.wrapping_mul(0x0000_0100_0000_01b3);
        }
        for b in self.projection_fingerprint.to_le_bytes() {
            h ^= u64::from(b);
            h = h.wrapping_mul(0x0000_0100_0000_01b3);
        }
        h ^= h >> 30;
        h = h.wrapping_mul(0xbf58_476d_1ce4_e5b9);
        h ^= h >> 27;
        h = h.wrapping_mul(0x94d0_49bb_1331_11eb);
        h ^= h >> 31;
        decoded_cache_step::shard_slot(h as usize, DECODED_CACHE_SHARDS)
    }
}

/// Point-in-time atomic observability snapshot for [`DecodedBatchCache`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DecodedCacheStats {
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
    pub erasure_invalidations: u64,
    pub resident_bytes: usize,
    pub entry_count: usize,
}

struct Node<V> {
    key: DecodedCacheKey,
    value: V,
    size_bytes: usize,
    reservation: Arc<MemoryReservation>,
    last_access: u64,
    prev: Option<usize>,
    next: Option<usize>,
}

struct Shard<V> {
    nodes: Vec<Option<Node<V>>>,
    free: Vec<usize>,
    head: Option<usize>,
    tail: Option<usize>,
    entries: BTreeMap<DecodedCacheKey, usize>,
    /// By unit alone: an erase purges a unit under every pool.
    unit_keys: BTreeMap<ObjectKey, BTreeSet<DecodedCacheKey>>,
}

impl<V> Default for Shard<V> {
    fn default() -> Self {
        Self {
            nodes: Vec::new(),
            free: Vec::new(),
            head: None,
            tail: None,
            entries: BTreeMap::new(),
            unit_keys: BTreeMap::new(),
        }
    }
}

impl<V: Clone> Shard<V> {
    #[allow(clippy::indexing_slicing, reason = "Every number comes from the free list, `entries`, `head`, `tail` or a link, and `clear` empties them with the slots.")]
    fn slot(&mut self, idx: usize) -> &mut Option<Node<V>> {
        &mut self.nodes[idx]
    }

    #[allow(clippy::expect_used, reason = "`remove_index` unlinks a node before it empties the slot, so no link or entry names an empty one. A list with a lost node would hide pages from an erasure.")]
    fn node(&mut self, idx: usize) -> &mut Node<V> {
        self.slot(idx).as_mut().expect("linked node exists")
    }

    fn link_front(&mut self, idx: usize) {
        let old_head = self.head;
        {
            let node = self.node(idx);
            node.prev = None;
            node.next = old_head;
        }
        if let Some(head_idx) = old_head {
            self.node(head_idx).prev = Some(idx);
        }
        (self.head, self.tail) = decoded_cache_step::ends_after_link(old_head, self.tail, idx);
    }

    fn unlink(&mut self, idx: usize) {
        let (prev, next) = {
            let node = self.node(idx);
            let pair = (node.prev, node.next);
            node.prev = None;
            node.next = None;
            pair
        };
        if let Some(prev_idx) = prev {
            self.node(prev_idx).next = next;
        }
        if let Some(next_idx) = next {
            self.node(next_idx).prev = prev;
        }
        (self.head, self.tail) = decoded_cache_step::ends_after_unlink(self.head, self.tail, prev, next);
    }

    fn move_to_front(&mut self, idx: usize) {
        if decoded_cache_step::is_front(self.head, idx) {
            return;
        }
        self.unlink(idx);
        self.link_front(idx);
    }

    fn get(&mut self, key: &DecodedCacheKey, tick: impl FnOnce() -> u64) -> Option<(V, Arc<MemoryReservation>)> {
        let idx = *self.entries.get(key)?;
        self.move_to_front(idx);
        let node = self.node(idx);
        node.last_access = tick();
        Some((node.value.clone(), Arc::clone(&node.reservation)))
    }

    fn tail_tick(&self) -> u64 {
        self.tail
            .and_then(|idx| self.nodes.get(idx).and_then(|slot| slot.as_ref()))
            .map_or(0, |node| node.last_access)
    }

    fn push_front(
        &mut self,
        key: DecodedCacheKey,
        value: V,
        size_bytes: usize,
        reservation: Arc<MemoryReservation>,
        tick: u64,
    ) {
        let idx = match self.free.pop() {
            Some(slot) => slot,
            None => {
                let slot = self.nodes.len();
                self.nodes.push(None);
                slot
            }
        };
        self.unit_keys
            .entry(key.unit.key().clone())
            .or_default()
            .insert(key.clone());
        self.entries.insert(key.clone(), idx);
        *self.slot(idx) = Some(Node {
            key,
            value,
            size_bytes,
            reservation,
            last_access: tick,
            prev: None,
            next: None,
        });
        self.link_front(idx);
    }

    fn remove_unit_key_ref(&mut self, key: &DecodedCacheKey) {
        let remaining = self.unit_keys.get_mut(key.unit.key()).map(|keys| {
            keys.remove(key);
            keys.len()
        });
        if decoded_cache_step::unit_emptied(remaining) {
            self.unit_keys.remove(key.unit.key());
        }
    }

    #[allow(clippy::expect_used, reason = "`unlink` has just read the node in this slot.")]
    fn remove_index(&mut self, idx: usize, detach_unit_index: bool) -> Node<V> {
        self.unlink(idx);
        let node = self.slot(idx).take().expect("removed node exists");
        self.free.push(idx);
        self.entries.remove(&node.key);
        if detach_unit_index {
            self.remove_unit_key_ref(&node.key);
        }
        node
    }

    fn remove_key(&mut self, key: &DecodedCacheKey) -> Option<Node<V>> {
        let idx = *self.entries.get(key)?;
        Some(self.remove_index(idx, true))
    }

    fn pop_lru(&mut self) -> Option<Node<V>> {
        let idx = self.tail?;
        Some(self.remove_index(idx, true))
    }

    fn remove_unit(&mut self, unit: &ObjectKey) -> Vec<Node<V>> {
        let Some(keys) = self.unit_keys.remove(unit) else {
            return Vec::new();
        };
        let mut removed = Vec::with_capacity(keys.len());
        for key in keys {
            if let Some(&idx) = self.entries.get(&key) {
                removed.push(self.remove_index(idx, false));
            }
        }
        removed
    }

    fn clear(&mut self) -> Vec<Node<V>> {
        self.head = None;
        self.tail = None;
        self.entries.clear();
        self.unit_keys.clear();
        self.free.clear();
        let mut removed = Vec::new();
        for slot in &mut self.nodes {
            if let Some(node) = slot.take() {
                removed.push(node);
            }
        }
        self.nodes.clear();
        removed
    }
}

#[repr(align(128))]
struct PaddedShard<V> {
    inner: Mutex<Shard<V>>,
    /// Monotonic access tick of this shard's LRU tail (`0` when the shard is empty).
    tail_tick: AtomicU64,
    hits: AtomicU64,
    misses: AtomicU64,
}

impl<V> Default for PaddedShard<V> {
    fn default() -> Self {
        Self {
            inner: Mutex::new(Shard::default()),
            tail_tick: AtomicU64::new(0),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
        }
    }
}

/// Passive 16-shard lock-striped O(1) bounded-LRU decoded page cache.
///
/// Stores immutable entries, cheap to clone, strictly funded by `MemoryBudget` reservations and
/// supports immediate per-unit cryptographic erasure invalidation via [`Self::invalidate_unit`].
pub struct DecodedBatchCache<V: Clone + Send + Sync + 'static> {
    shards: [PaddedShard<V>; DECODED_CACHE_SHARDS],
    memory: Arc<MemoryBudget>,
    max_bytes: usize,
    access_tick: AtomicU64,
    evict_cursor: AtomicUsize,
    evictions: AtomicU64,
    erasure_invalidations: AtomicU64,
    resident_bytes: AtomicUsize,
    entry_count: AtomicUsize,
}

impl<V: Clone + Send + Sync + 'static> DecodedBatchCache<V> {
    /// Creates a sharded bounded-LRU cache whose entries are strictly charged to a child scope
    /// of `parent_memory` capped at `max_bytes`.
    pub fn new(max_bytes: usize, parent_memory: Arc<MemoryBudget>) -> Self {
        let effective_max = decoded_cache_step::effective_limit(max_bytes, parent_memory.limit_bytes());
        let memory = parent_memory.scope_with_limit(effective_max);
        Self {
            shards: std::array::from_fn(|_| PaddedShard::default()),
            memory,
            max_bytes: effective_max,
            access_tick: AtomicU64::new(1),
            evict_cursor: AtomicUsize::new(0),
            evictions: AtomicU64::new(0),
            erasure_invalidations: AtomicU64::new(0),
            resident_bytes: AtomicUsize::new(0),
            entry_count: AtomicUsize::new(0),
        }
    }

    pub fn max_bytes(&self) -> usize {
        self.max_bytes
    }

    pub fn resident_bytes(&self) -> usize {
        self.resident_bytes.load(Ordering::Acquire)
    }

    pub fn entry_count(&self) -> usize {
        self.entry_count.load(Ordering::Acquire)
    }

    pub fn memory(&self) -> &Arc<MemoryBudget> {
        &self.memory
    }

    pub fn stats(&self) -> DecodedCacheStats {
        let mut hits = 0u64;
        let mut misses = 0u64;
        for shard in &self.shards {
            hits = hits.saturating_add(shard.hits.load(Ordering::Relaxed));
            misses = misses.saturating_add(shard.misses.load(Ordering::Relaxed));
        }
        DecodedCacheStats {
            hits,
            misses,
            evictions: self.evictions.load(Ordering::Relaxed),
            erasure_invalidations: self.erasure_invalidations.load(Ordering::Relaxed),
            resident_bytes: self.resident_bytes.load(Ordering::Acquire),
            entry_count: self.entry_count.load(Ordering::Acquire),
        }
    }

    /// O(1) lookup: promotes the entry to MRU in its shard and returns a clone of it on hit.
    pub fn get(&self, key: &DecodedCacheKey) -> Option<V> {
        self.get_if(key, |_| true).map(|(value, _)| value)
    }

    /// Scheduling hint only. Leave recency and hit counters to the actual lookup.
    pub(crate) fn contains(&self, key: &DecodedCacheKey) -> bool {
        decoded_cache_step::lookup_enabled(self.max_bytes)
            && self.shard(key.shard_index()).inner.lock().entries.contains_key(key)
    }

    #[allow(clippy::indexing_slicing, reason = "`shard_slot` is proved to stay below the number of shards.")]
    fn shard(&self, idx: usize) -> &PaddedShard<V> {
        &self.shards[decoded_cache_step::shard_slot(idx, DECODED_CACHE_SHARDS)]
    }

    fn next_tick(&self) -> u64 {
        self.access_tick.fetch_add(1, Ordering::Relaxed).max(1)
    }

    pub(crate) fn get_if(&self, key: &DecodedCacheKey, accepts: impl FnOnce(&V) -> bool) -> Option<(V, Arc<MemoryReservation>)> {
        let shard_idx = key.shard_index();
        if !decoded_cache_step::lookup_enabled(self.max_bytes) {
            self.shard(shard_idx).misses.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        let shard = self.shard(shard_idx);
        let candidate = {
            let mut guard = shard.inner.lock();
            let hit = guard.get(key, || self.next_tick());
            if hit.is_some() {
                shard.tail_tick.store(guard.tail_tick(), Ordering::Relaxed);
            }
            hit
        };
        let hit = candidate.filter(|(value, _)| accepts(value));
        if hit.is_some() {
            shard.hits.fetch_add(1, Ordering::Relaxed);
        } else {
            shard.misses.fetch_add(1, Ordering::Relaxed);
        }
        hit
    }

    /// Inserts `value` accounting `size_bytes` strictly against [`MemoryBudget`].
    ///
    /// Evicts LRU entries as needed to stay within `max_bytes` and parent `MemoryBudget`.
    /// Returns `true` if cached, or `false` if the entry cannot fit within the available budget.
    pub fn insert(&self, key: DecodedCacheKey, value: V, size_bytes: usize) -> bool {
        self.insert_held(key, value, size_bytes).is_some()
    }

    /// As [`Self::insert`], answering with the entry's reservation for a caller that also reads the value it cached.
    pub fn insert_held(&self, key: DecodedCacheKey, value: V, size_bytes: usize) -> Option<Arc<MemoryReservation>> {
        if !decoded_cache_step::admits(self.max_bytes, size_bytes) {
            return None;
        }
        let shard_idx = key.shard_index();
        match self.insert_local(shard_idx, key, value, size_bytes) {
            Ok(reservation) => Some(reservation),
            Err((key, value)) => {
                let reservation = self.reserve_across(size_bytes)?;
                Some(self.finish_insert(shard_idx, key, value, size_bytes, reservation))
            }
        }
    }

    /// Fast path: replacement and insertion under one shard lock when budget is available.
    /// When eviction is needed, return the entry so global oldest-tail LRU picks the victim across all shards
    /// instead of cannibalizing fresh entries that happen to share `shard_idx`.
    fn insert_local(
        &self, shard_idx: usize, key: DecodedCacheKey, value: V, size_bytes: usize,
    ) -> Result<Arc<MemoryReservation>, (DecodedCacheKey, V)> {
        let padded = self.shard(shard_idx);
        let mut shard = padded.inner.lock();
        if let Some(old) = shard.remove_key(&key) {
            padded.tail_tick.store(shard.tail_tick(), Ordering::Relaxed);
            self.account_removed(old.size_bytes, 1);
            // Dropped before reserving, so replacing an entry reuses its credit.
            drop(old);
        }
        let Some(reservation) = self.memory.try_reserve(size_bytes) else { return Err((key, value)); };
        let tick = self.next_tick();
        shard.push_front(key, value, size_bytes, Arc::clone(&reservation), tick);
        padded.tail_tick.store(shard.tail_tick(), Ordering::Relaxed);
        self.account_added(size_bytes);
        Ok(reservation)
    }

    /// Cross-shard global-LRU eviction path: scans atomic tail ticks lock-free, then locks only
    /// one shard at a time so lock-order deadlocks are impossible.
    fn reserve_across(&self, size_bytes: usize) -> Option<Arc<MemoryReservation>> {
        loop {
            if let Some(reservation) = self.memory.try_reserve(size_bytes) {
                return Some(reservation);
            }
            let Some(node) = self.evict_oldest_tail() else {
                return self.memory.try_reserve(size_bytes);
            };
            drop(node);
        }
    }

    /// Evicts the LRU tail from whichever shard holds the globally oldest access tick.
    fn evict_oldest_tail(&self) -> Option<Node<V>> {
        let start = self.sweep_start();
        let mut oldest: Option<(u64, usize)> = None;
        for offset in 0..DECODED_CACHE_SHARDS {
            let idx = decoded_cache_step::sweep_slot(start, offset, DECODED_CACHE_SHARDS);
            let tick = self.shard(idx).tail_tick.load(Ordering::Relaxed);
            if tick != 0 && oldest.is_none_or(|(best_tick, _)| tick < best_tick) {
                oldest = Some((tick, idx));
            }
        }
        if let Some((_, idx)) = oldest
            && let Some(node) = self.evict_shard(idx)
        {
            return Some(node);
        }
        for offset in 0..DECODED_CACHE_SHARDS {
            let idx = decoded_cache_step::sweep_slot(start, offset, DECODED_CACHE_SHARDS);
            if let Some(node) = self.evict_shard(idx) {
                return Some(node);
            }
        }
        None
    }

    fn sweep_start(&self) -> usize {
        decoded_cache_step::shard_slot(self.evict_cursor.fetch_add(1, Ordering::Relaxed), DECODED_CACHE_SHARDS)
    }

    fn evict_shard(&self, idx: usize) -> Option<Node<V>> {
        let padded = self.shard(idx);
        let node = {
            let mut guard = padded.inner.lock();
            let node = guard.pop_lru();
            padded.tail_tick.store(guard.tail_tick(), Ordering::Relaxed);
            node
        }?;
        self.account_removed(node.size_bytes, 1);
        self.evictions.fetch_add(1, Ordering::Relaxed);
        Some(node)
    }

    fn finish_insert(
        &self,
        shard_idx: usize,
        key: DecodedCacheKey,
        value: V,
        size_bytes: usize,
        reservation: Arc<MemoryReservation>,
    ) -> Arc<MemoryReservation> {
        let padded = self.shard(shard_idx);
        let mut shard = padded.inner.lock();
        if let Some(old) = shard.remove_key(&key) {
            self.account_removed(old.size_bytes, 1);
            drop(old);
        }
        let tick = self.next_tick();
        shard.push_front(key, value, size_bytes, Arc::clone(&reservation), tick);
        padded.tail_tick.store(shard.tail_tick(), Ordering::Relaxed);
        self.account_added(size_bytes);
        reservation
    }

    /// Drops nodes that left their shard, and counts them.
    fn release(&self, removed: Vec<Node<V>>) -> usize {
        let count = removed.len();
        let bytes: usize = removed.iter().map(|node| node.size_bytes).sum();
        self.account_removed(bytes, count);
        count
    }

    /// Cryptographic erasure invalidation: immediately purges EVERY cached decoded page belonging
    /// to `unit` across all pools, shards and projection fingerprints, dropping their [`MemoryReservation`]s.
    ///
    /// Returns the number of cached entries purged.
    pub fn invalidate_unit(&self, unit: &ObjectKey) -> usize {
        let mut purged_entries = 0usize;
        for shard in &self.shards {
            let removed = {
                let mut guard = shard.inner.lock();
                let removed = guard.remove_unit(unit);
                shard.tail_tick.store(guard.tail_tick(), Ordering::Relaxed);
                removed
            };
            purged_entries = decoded_cache_step::purged_total(purged_entries, self.release(removed));
        }
        if purged_entries > 0 {
            self.erasure_invalidations
                .fetch_add(purged_entries as u64, Ordering::Relaxed);
        }
        purged_entries
    }

    /// Evicts LRU entries across shards until at least `target_bytes` have been released back
    /// to [`MemoryBudget`] or the cache is empty. Returns the total bytes freed.
    /// An entry a reader still holds leaves the cache but frees nothing until that reader drops it.
    pub fn evict_for_pressure(&self, target_bytes: usize) -> usize {
        if decoded_cache_step::pressure_idle(target_bytes, self.resident_bytes()) {
            return 0;
        }
        let mut freed = 0usize;
        while !decoded_cache_step::pressure_met(freed, target_bytes) {
            let Some(node) = self.evict_oldest_tail() else { break; };
            let held = Arc::strong_count(&node.reservation) > 1;
            freed = decoded_cache_step::freed_after(freed, node.size_bytes, held);
            drop(node);
        }
        freed
    }

    /// Drops every cached entry across all shards and releases all [`MemoryBudget`] reservations.
    pub fn clear(&self) -> usize {
        let mut cleared = 0usize;
        for shard in &self.shards {
            let removed = {
                let mut guard = shard.inner.lock();
                let removed = guard.clear();
                shard.tail_tick.store(0, Ordering::Relaxed);
                removed
            };
            cleared = decoded_cache_step::purged_total(cleared, self.release(removed));
        }
        cleared
    }

    fn account_added(&self, bytes: usize) {
        self.resident_bytes.fetch_add(bytes, Ordering::AcqRel);
        self.entry_count.fetch_add(1, Ordering::AcqRel);
    }

    fn account_removed(&self, bytes: usize, count: usize) {
        self.resident_bytes.fetch_sub(bytes, Ordering::AcqRel);
        self.entry_count.fetch_sub(count, Ordering::AcqRel);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Barrier};

    use super::*;

    fn unit(name: &str) -> ObjectKey {
        ObjectKey::new(name).unwrap()
    }

    fn page_of(unit: ObjectKey, page: usize, projection_fingerprint: u64) -> DecodedCacheKey {
        DecodedCacheKey::new(ScopedKey::new(PoolId(1), unit), page, projection_fingerprint)
    }

    #[test]
    fn a_unit_cached_by_one_pool_is_absent_from_every_other_and_an_erase_purges_it_from_all() {
        let budget = MemoryBudget::new(64 << 10);
        let cache: DecodedBatchCache<Arc<u64>> = DecodedBatchCache::new(32 << 10, Arc::clone(&budget));
        let shared = unit("unit/a");
        let of = |pool| DecodedCacheKey::new(ScopedKey::new(PoolId(pool), shared.clone()), 0, 1);

        assert!(cache.insert(of(1), Arc::new(10), 64));
        assert!(cache.get(&of(2)).is_none());
        assert!(cache.insert(of(2), Arc::new(20), 64));
        assert_eq!((*cache.get(&of(1)).unwrap(), *cache.get(&of(2)).unwrap()), (10, 20));
        assert_eq!(cache.invalidate_unit(&shared), 2);
        assert!(cache.get(&of(1)).is_none() && cache.get(&of(2)).is_none());
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn one_byte_cache_hints_preserve_lookup_counters() {
        let cache = DecodedBatchCache::new(1, MemoryBudget::new(1));
        let key = page_of(unit("unit/a"), 0, 1);
        assert!(!cache.contains(&key));
        assert!(cache.insert(key.clone(), 42u8, 1));
        assert!(cache.contains(&key));
        let stats = cache.stats();
        assert_eq!((stats.hits, stats.misses), (0, 0));
        assert_eq!(cache.get(&key), Some(42));
    }

    #[test]
    fn hot_decoded_cache_hits_return_same_arc_with_zero_repeat_decodes() {
        let budget = MemoryBudget::new(64 << 10);
        let cache: DecodedBatchCache<Arc<Vec<u8>>> = DecodedBatchCache::new(32 << 10, Arc::clone(&budget));

        let k_full = page_of(unit("unit/a"), 0, 1);
        let k_proj = page_of(unit("unit/a"), 0, 2);

        assert!(cache.get(&k_full).is_none());
        let full_val = Arc::new(vec![0xAA; 1024]);
        let proj_val = Arc::new(vec![0xBB; 512]);
        assert!(cache.insert(k_full.clone(), Arc::clone(&full_val), 1024));
        assert!(cache.insert(k_proj.clone(), Arc::clone(&proj_val), 512));

        // Different projection fingerprints on the same (unit, page) must never collide.
        let hit_full = cache.get(&k_full).unwrap();
        let hit_proj = cache.get(&k_proj).unwrap();
        assert!(Arc::ptr_eq(&hit_full, &full_val));
        assert!(Arc::ptr_eq(&hit_proj, &proj_val));

        let stats = cache.stats();
        assert_eq!(stats.hits, 2);
        assert_eq!(stats.misses, 1);
        assert_eq!(stats.evictions, 0);
        assert_eq!(stats.erasure_invalidations, 0);
        assert_eq!(stats.resident_bytes, 1536);
        assert_eq!(stats.entry_count, 2);
        assert_eq!(budget.used_bytes(), 1536);
    }

    #[test]
    fn lru_eviction_enforces_strict_byte_cap_and_preserves_hot_entries() {
        let budget = MemoryBudget::new(4096);
        // Cap at exactly 300 bytes -> at most 3 entries of 100 bytes each.
        let cache: DecodedBatchCache<Arc<u64>> = DecodedBatchCache::new(300, Arc::clone(&budget));

        let u = unit("unit/hot");
        // Find 4 keys that land in the same shard so LRU ordering within a shard is exact.
        let target_shard = page_of(u.clone(), 0, 1).shard_index();
        let mut same_shard_keys = Vec::new();
        let mut page = 0usize;
        while same_shard_keys.len() < 4 {
            let k = page_of(u.clone(), page, 1);
            if k.shard_index() == target_shard {
                same_shard_keys.push(k);
            }
            page += 1;
        }

        assert!(cache.insert(same_shard_keys[0].clone(), Arc::new(10), 100));
        assert!(cache.insert(same_shard_keys[1].clone(), Arc::new(20), 100));
        assert!(cache.insert(same_shard_keys[2].clone(), Arc::new(30), 100));
        assert_eq!(cache.resident_bytes(), 300);
        assert_eq!(budget.used_bytes(), 300);

        // Touch key[0] so key[1] becomes the least-recently-used entry in the shard.
        assert_eq!(*cache.get(&same_shard_keys[0]).unwrap(), 10);

        // Inserting key[3] (100 bytes) must evict key[1] (LRU) while preserving key[0] and key[2].
        assert!(cache.insert(same_shard_keys[3].clone(), Arc::new(40), 100));
        assert_eq!(cache.resident_bytes(), 300);
        assert_eq!(budget.used_bytes(), 300);
        assert!(cache.get(&same_shard_keys[1]).is_none());
        assert_eq!(*cache.get(&same_shard_keys[0]).unwrap(), 10);
        assert_eq!(*cache.get(&same_shard_keys[2]).unwrap(), 30);
        assert_eq!(*cache.get(&same_shard_keys[3]).unwrap(), 40);
        assert_eq!(cache.stats().evictions, 1);

        // An entry larger than max_bytes is rejected cleanly without disturbing resident entries.
        assert!(!cache.insert(page_of(u, 999, 1), Arc::new(999), 301));
        assert_eq!(cache.resident_bytes(), 300);
        assert_eq!(budget.used_bytes(), 300);
    }

    #[test]
    fn cross_shard_eviction_and_pressure_shedding_respect_memory_budget() {
        let budget = MemoryBudget::new(1000);
        let cache: DecodedBatchCache<Arc<usize>> = DecodedBatchCache::new(1000, Arc::clone(&budget));

        for page in 0..32usize {
            let key = page_of(unit("unit/spread"), page, 7);
            assert!(cache.insert(key, Arc::new(page), 100));
            assert!(cache.resident_bytes() <= 1000);
            assert!(budget.used_bytes() <= 1000);
        }
        assert_eq!(cache.resident_bytes(), 1000);
        assert_eq!(cache.entry_count(), 10);
        assert_eq!(cache.stats().evictions, 22);

        // External pressure shedding drops at least the requested bytes immediately.
        let freed = cache.evict_for_pressure(350);
        assert!(freed >= 350);
        assert_eq!(cache.resident_bytes(), 1000 - freed);
        assert_eq!(budget.used_bytes(), 1000 - freed);

        // External reservation fills the remaining budget; further inserts fail gracefully.
        let held = budget.reserve(budget.limit_bytes() - budget.used_bytes()).unwrap();
        assert_eq!(budget.used_bytes(), 1000);
        // Evicting existing cache entries makes room for a small insert, but a 900-byte insert fails.
        assert!(!cache.insert(page_of(unit("unit/big"), 0, 1), Arc::new(1), 900));
        drop(held);
    }

    #[test]
    fn invalidate_unit_immediately_purges_all_pages_and_projections_and_releases_memory() {
        let budget = MemoryBudget::new(1 << 20);
        let cache: DecodedBatchCache<Arc<Vec<u8>>> = DecodedBatchCache::new(512 << 10, Arc::clone(&budget));

        let erased_unit = unit("unit/erased-tenant");
        let surviving_unit = unit("unit/surviving-tenant");

        // Populate 20 pages x 3 projections for erased_unit (spread across all 16 shards).
        for page in 0..20usize {
            for fp in [1u64, 2, 3] {
                assert!(cache.insert(
                    page_of(erased_unit.clone(), page, fp),
                    Arc::new(vec![1; 256]),
                    256,
                ));
            }
        }
        // Populate 5 pages for surviving_unit.
        for page in 0..5usize {
            assert!(cache.insert(
                page_of(surviving_unit.clone(), page, 1),
                Arc::new(vec![2; 512]),
                512,
            ));
        }

        let expected_before = 60 * 256 + 5 * 512;
        assert_eq!(cache.resident_bytes(), expected_before);
        assert_eq!(budget.used_bytes(), expected_before);
        assert_eq!(cache.entry_count(), 65);

        // Cryptographic erasure invalidation purges every page & projection of erased_unit immediately.
        let purged = cache.invalidate_unit(&erased_unit);
        assert_eq!(purged, 60);
        assert_eq!(cache.resident_bytes(), 5 * 512);
        assert_eq!(budget.used_bytes(), 5 * 512);
        assert_eq!(cache.entry_count(), 5);
        assert_eq!(cache.stats().erasure_invalidations, 60);

        for page in 0..20usize {
            for fp in [1u64, 2, 3] {
                assert!(cache.get(&page_of(erased_unit.clone(), page, fp)).is_none());
            }
        }
        for page in 0..5usize {
            assert!(cache.get(&page_of(surviving_unit.clone(), page, 1)).is_some());
        }

        // Idempotent second invalidation purges 0 entries.
        assert_eq!(cache.invalidate_unit(&erased_unit), 0);
        assert_eq!(cache.stats().erasure_invalidations, 60);
    }

    #[test]
    fn sharded_concurrent_reads_writes_evictions_and_invalidations_remain_consistent() {
        let budget = MemoryBudget::new(16 * 1024);
        let cache = Arc::new(DecodedBatchCache::<Arc<usize>>::new(8 * 1024, Arc::clone(&budget)));
        let threads = 8usize;
        let barrier = Arc::new(Barrier::new(threads));

        std::thread::scope(|scope| {
            for tid in 0..threads {
                let cache = Arc::clone(&cache);
                let barrier = Arc::clone(&barrier);
                scope.spawn(move || {
                    barrier.wait();
                    let u_hot = unit(&format!("unit/hot-{}", tid % 4));
                    let u_ephemeral = unit(&format!("unit/ephemeral-{tid}"));
                    for iter in 0..250usize {
                        let (page, fp) = if iter % 3 == 0 {
                            (iter % 4, 0u64)
                        } else {
                            ((tid * 31 + iter) % 64, (iter % 3) as u64)
                        };
                        let key = page_of(u_hot.clone(), page, fp);
                        if cache.get(&key).is_none() {
                            cache.insert(key, Arc::new(page), 128);
                        }
                        let ekey = page_of(u_ephemeral.clone(), iter % 8, 99);
                        cache.insert(ekey, Arc::new(iter), 128);
                        if iter % 25 == 0 {
                            cache.invalidate_unit(&u_ephemeral);
                        }
                        assert!(cache.resident_bytes() <= cache.max_bytes());
                    }
                });
            }
        });

        // After all threads complete, accounting must match MemoryBudget exactly and clear to 0.
        let stats = cache.stats();
        assert_eq!(stats.resident_bytes, budget.used_bytes());
        assert!(stats.resident_bytes <= cache.max_bytes());
        assert!(stats.hits > 0);
        assert!(stats.evictions > 0);
        assert!(stats.erasure_invalidations > 0);

        cache.clear();
        assert_eq!(cache.resident_bytes(), 0);
        assert_eq!(cache.entry_count(), 0);
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn sharded_hit_and_miss_counters_aggregate_exact_totals_across_threads() {
        let budget = MemoryBudget::new(1 << 20);
        let cache = Arc::new(DecodedBatchCache::<Arc<usize>>::new(1 << 20, Arc::clone(&budget)));
        let u = unit("unit/sharded-counters");
        let num_pages = 32usize;
        for p in 0..num_pages {
            assert!(cache.insert(page_of(u.clone(), p, 1), Arc::new(p), 64));
        }

        let threads = 8usize;
        let iters = 1000usize;
        let barrier = Arc::new(Barrier::new(threads));
        std::thread::scope(|scope| {
            for tid in 0..threads {
                let cache = Arc::clone(&cache);
                let barrier = Arc::clone(&barrier);
                let u = u.clone();
                scope.spawn(move || {
                    barrier.wait();
                    for i in 0..iters {
                        let hit_key = page_of(u.clone(), (tid * 7 + i) % num_pages, 1);
                        assert!(cache.get(&hit_key).is_some());
                        let miss_key = page_of(u.clone(), num_pages + ((tid + i) % 16), 1);
                        assert!(cache.get(&miss_key).is_none());
                    }
                });
            }
        });

        let stats = cache.stats();
        assert_eq!(stats.hits, (threads * iters) as u64);
        assert_eq!(stats.misses, (threads * iters) as u64);
    }

    #[test]
    fn eviction_prefers_globally_older_entries_in_other_shards_over_fresh_local_entries() {
        let budget = MemoryBudget::new(1000);
        let cache: DecodedBatchCache<Arc<u64>> = DecodedBatchCache::new(1000, Arc::clone(&budget));
        let u = unit("unit/global-lru");

        // Place a large hot entry (400 B) in shard S.
        let hot = page_of(u.clone(), 0, 1);
        let hot_shard = hot.shard_index();
        assert!(cache.insert(hot.clone(), Arc::new(1), 400));

        // Fill the remaining 600 B with older entries in other shards.
        let mut stale_other = Vec::new();
        let mut page = 1usize;
        while stale_other.len() < 6 {
            let k = page_of(u.clone(), page, 1);
            if k.shard_index() != hot_shard {
                assert!(cache.insert(k.clone(), Arc::new(page as u64), 100));
                stale_other.push(k);
            }
            page += 1;
        }
        // Touch `hot` so it is strictly newer than every entry in other shards.
        assert_eq!(*cache.get(&hot).unwrap(), 1);

        // Find another key hashing to `hot_shard` and insert it (100 B).
        // Global LRU must evict the oldest stale entry from another shard, NOT `hot`.
        let mut local_new = page_of(u.clone(), page, 1);
        while local_new.shard_index() != hot_shard {
            page += 1;
            local_new = page_of(u.clone(), page, 1);
        }
        assert!(cache.insert(local_new.clone(), Arc::new(999), 100));
        assert_eq!(*cache.get(&hot).unwrap(), 1, "fresh hot entry in target shard must not be cannibalized");
        assert_eq!(*cache.get(&local_new).unwrap(), 999);
        assert!(cache.get(&stale_other[0]).is_none(), "oldest entry across all shards should be evicted first");
        assert_eq!(cache.resident_bytes(), 1000);
    }
}
