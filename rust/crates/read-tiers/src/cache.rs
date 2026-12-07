//! Unified memory/disk admission budget (Monitor Object) and index-supplied view keys (Pass L §3.3).
//!
//! `rtdb-read-tiers` holds no keys and no plaintext: decoded index views are opaque `Cached` values
//! keyed by index-supplied [`ViewKey`], and the unit crate's plaintext tier charges this same
//! [`CacheBudget`] via [`CacheBudget::charge_plaintext`].

use std::{
    any::Any,
    collections::HashMap,
    ops::Range,
    sync::{Arc, atomic::{AtomicU64, Ordering}},
};

use parking_lot::Mutex;
use rtdb_blob::{
    error::{Error, Result},
    key::ObjectKey,
    read_reservation::RetainedBytes,
};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_effects::Monotonic;

/// Opaque buffer-pool view key supplied by the index layer (Pass L §2, I01-50).
/// Replaces storage's hardcoded `cache::View` enum so read tiers know nothing of index structures.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ViewKey {
    pub kind: u16,
    pub ordinal: u64,
}

impl ViewKey {
    pub const fn new(kind: u16, ordinal: u64) -> Self {
        Self { kind, ordinal }
    }
}

/// A decoded view held in a buffer pool; it retains the reservation `admit` gave for it.
pub trait Cached: Any + Send + Sync {
    /// Whether a reader still holds what this value retains, so that evicting it would free nothing.
    fn in_use(&self) -> bool {
        false
    }
}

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

/// Slot key in the shared LRU: either whole-object bytes or an index-supplied [`ViewKey`].
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub enum BudgetSlot {
    Object,
    View(ViewKey),
}

/// One opaque cached entry stored in the unified [`CacheBudget`] Monitor Object.
pub struct BudgetEntry {
    pub value: Arc<dyn Any + Send + Sync>,
    idle_fn: fn(&(dyn Any + Send + Sync)) -> bool,
    _overhead: Option<Arc<MemoryReservation>>,
}

impl BudgetEntry {
    pub fn new(
        value: Arc<dyn Any + Send + Sync>,
        idle_fn: fn(&(dyn Any + Send + Sync)) -> bool,
        overhead: Option<Arc<MemoryReservation>>,
    ) -> Self {
        Self { value, idle_fn, _overhead: overhead }
    }

    pub fn is_idle(&self) -> bool {
        Arc::strong_count(&self.value) == 1 && (self.idle_fn)(self.value.as_ref())
    }
}

struct LruEntry {
    pool: u64,
    key: ObjectKey,
    slot: BudgetSlot,
    entry: BudgetEntry,
}

const NIL: usize = usize::MAX;
struct Node {
    prev: usize,
    next: usize,
    entry: Option<LruEntry>,
}

struct Lru {
    index: HashMap<u64, HashMap<ObjectKey, HashMap<BudgetSlot, usize>>>,
    nodes: Vec<Node>,
    free: Vec<usize>,
    head: usize,
    tail: usize,
}

impl Lru {
    fn new() -> Self {
        Self {
            index: HashMap::new(),
            nodes: Vec::new(),
            free: Vec::new(),
            head: NIL,
            tail: NIL,
        }
    }

    fn find(&self, pool: u64, key: &ObjectKey, slot: BudgetSlot) -> Option<usize> {
        self.index.get(&pool)?.get(key)?.get(&slot).copied()
    }

    fn value(&self, node: usize) -> Option<&BudgetEntry> {
        self.nodes[node].entry.as_ref().map(|e| &e.entry)
    }

    fn unlink(&mut self, node: usize) {
        let (prev, next) = (self.nodes[node].prev, self.nodes[node].next);
        if prev == NIL {
            self.head = next;
        } else {
            self.nodes[prev].next = next;
        }
        if next == NIL {
            self.tail = prev;
        } else {
            self.nodes[next].prev = prev;
        }
    }

    fn push_front(&mut self, node: usize) {
        self.nodes[node].prev = NIL;
        self.nodes[node].next = self.head;
        if self.head == NIL {
            self.tail = node;
        } else {
            self.nodes[self.head].prev = node;
        }
        self.head = node;
    }

    fn touch(&mut self, node: usize) {
        if self.head != node {
            self.unlink(node);
            self.push_front(node);
        }
    }

    fn insert(
        &mut self,
        pool: u64,
        key: ObjectKey,
        slot: BudgetSlot,
        entry: BudgetEntry,
    ) -> Option<BudgetEntry> {
        if let Some(node) = self.find(pool, &key, slot) {
            self.touch(node);
            return self.nodes[node]
                .entry
                .as_mut()
                .map(|existing| std::mem::replace(&mut existing.entry, entry));
        }
        let node = Node { prev: NIL, next: NIL, entry: Some(LruEntry { pool, key: key.clone(), slot, entry }) };
        let index = match self.free.pop() {
            Some(index) => {
                self.nodes[index] = node;
                index
            }
            None => {
                self.nodes.push(node);
                self.nodes.len() - 1
            }
        };
        self.index.entry(pool).or_default().entry(key).or_default().insert(slot, index);
        self.push_front(index);
        None
    }

    fn remove(&mut self, node: usize) -> Option<BudgetEntry> {
        let LruEntry { pool, key, slot, entry } = self.nodes[node].entry.take()?;
        self.unlink(node);
        self.free.push(node);
        if let Some(files) = self.index.get_mut(&pool) {
            if let Some(slots) = files.get_mut(&key) {
                slots.remove(&slot);
                if slots.is_empty() {
                    files.remove(&key);
                }
            }
            if files.is_empty() {
                self.index.remove(&pool);
            }
        }
        Some(entry)
    }

    fn evict(&mut self, evictable: impl Fn(&LruEntry) -> bool) -> Option<BudgetEntry> {
        let mut node = self.tail;
        while node != NIL {
            if self.nodes[node].entry.as_ref().is_some_and(&evictable) {
                return self.remove(node);
            }
            node = self.nodes[node].prev;
        }
        None
    }

    fn remove_key(&mut self, pool: u64, key: &ObjectKey) -> Vec<BudgetEntry> {
        let nodes: Vec<_> = self
            .index
            .get(&pool)
            .and_then(|files| files.get(key))
            .into_iter()
            .flat_map(|slots| slots.values().copied())
            .collect();
        nodes.into_iter().filter_map(|node| self.remove(node)).collect()
    }

    fn remove_pool(&mut self, pool: u64) -> Vec<BudgetEntry> {
        let nodes: Vec<usize> = self
            .index
            .get(&pool)
            .into_iter()
            .flat_map(|files| files.values().flat_map(|slots| slots.values().copied()))
            .collect();
        nodes.into_iter().filter_map(|node| self.remove(node)).collect()
    }
}

/// Monitor Object: the ONE memory/disk admission ceiling shared by every buffer pool and by the
/// unit crate's plaintext tier (Pass L §2, §3.3, I01-49).
/// A reservation that does not fit evicts the least recently used idle entries until it does.
pub struct CacheBudget {
    monotonic: Arc<dyn Monotonic>,
    memory: Arc<MemoryBudget>,
    lru: Mutex<Lru>,
    pools: AtomicU64,
    misses: AtomicU64,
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
            lru: Mutex::new(Lru::new()),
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

    pub fn misses(&self) -> u64 {
        self.misses.load(Ordering::Relaxed)
    }

    pub fn missed(&self) {
        self.misses.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_batch_requests(&self) -> u64 {
        self.record_batch_requests.load(Ordering::Relaxed)
    }

    pub fn record_batch_requested(&self) {
        self.record_batch_requests.fetch_add(1, Ordering::Relaxed);
    }

    fn limit_error(&self, requested: usize) -> Error {
        Error::MemoryLimit {
            requested,
            limit: self.limit_bytes(),
            retained: self.retained_bytes(),
        }
    }

    /// Reserves `bytes` in `scope`, evicting idle LRU entries across all pools sharing this budget.
    pub fn reserve_in(&self, scope: &Arc<MemoryBudget>, bytes: usize) -> Result<Arc<MemoryReservation>> {
        if bytes > self.limit_bytes() {
            return Err(self.limit_error(bytes));
        }
        loop {
            if let Ok(reservation) = scope.reserve(bytes) {
                return Ok(reservation);
            }
            let evicted = self.lru.lock().evict(|entry| entry.entry.is_idle());
            match evicted {
                Some(evicted) => drop(evicted),
                None => return Err(self.limit_error(bytes)),
            }
        }
    }

    /// Charges the unit crate's plaintext tier against this unified admission budget, evicting
    /// idle buffer-pool entries when necessary (Pass L §3.3).
    pub fn charge_plaintext(&self, bytes: usize) -> Result<Arc<MemoryReservation>> {
        self.reserve_in(&self.memory, bytes)
    }

    /// Looks up and touches an entry in the unified LRU.
    pub fn get(&self, pool: u64, key: &ObjectKey, slot: BudgetSlot) -> Option<Arc<dyn Any + Send + Sync>> {
        let mut lru = self.lru.lock();
        let node = lru.find(pool, key, slot)?;
        lru.touch(node);
        lru.value(node).map(|entry| Arc::clone(&entry.value))
    }

    /// Inserts or replaces an entry in the unified LRU, dropping any replaced value outside the lock.
    pub fn insert(&self, pool: u64, key: ObjectKey, slot: BudgetSlot, entry: BudgetEntry) {
        let replaced = self.lru.lock().insert(pool, key, slot, entry);
        drop(replaced);
    }

    /// Removes one slot if `predicate` holds while locked; drops the removed entry outside the lock.
    pub fn remove_if(
        &self,
        pool: u64,
        key: &ObjectKey,
        slot: BudgetSlot,
        predicate: impl FnOnce(&BudgetEntry) -> bool,
    ) -> bool {
        let removed = {
            let mut lru = self.lru.lock();
            match lru.find(pool, key, slot) {
                Some(node) if lru.value(node).is_some_and(predicate) => lru.remove(node),
                _ => None,
            }
        };
        let existed = removed.is_some();
        drop(removed);
        existed
    }

    /// Evicts one idle entry belonging to `pool` and `slot` (used by metadata-budgeted pools).
    pub fn evict_one_in_pool(&self, pool: u64, slot: BudgetSlot) -> bool {
        let evicted = self
            .lru
            .lock()
            .evict(|entry| entry.pool == pool && entry.slot == slot && entry.entry.is_idle());
        let existed = evicted.is_some();
        drop(evicted);
        existed
    }

    /// Drops every cached object and view for `(pool, key)`.
    pub fn remove_key(&self, pool: u64, key: &ObjectKey) {
        let removed = self.lru.lock().remove_key(pool, key);
        drop(removed);
    }

    /// Drops every cached entry belonging to `pool`.
    pub fn remove_pool(&self, pool: u64) {
        let removed = self.lru.lock().remove_pool(pool);
        drop(removed);
    }
}

/// Overhead estimate for one view entry in the LRU.
pub fn view_overhead(key: &ObjectKey) -> usize {
    key.as_str()
        .len()
        .saturating_mul(2)
        .saturating_add(2 * std::mem::size_of::<Node>() + 256)
}
