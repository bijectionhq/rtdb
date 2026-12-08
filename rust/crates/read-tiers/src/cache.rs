//! Unified memory/disk admission budget (Monitor Object) and typed residency slots (Pass L §3.3, Pass K §2).
//!
//! `rtdb-read-tiers` holds no keys and no plaintext: decoded views, decoded pages, and live
//! side-index state are opaque [`Cached`] values keyed by their typed family, and the unit
//! crate's plaintext tier charges this same [`CacheBudget`] via [`CacheBudget::charge_plaintext`].

use std::{
    any::{Any, TypeId},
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

/// Typed residency key for a decoded page within a persisted object (Pass K §2, K-26).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct DecodedPageKey {
    pub kind: u16,
    pub object: ObjectKey,
    pub offset: u64,
    pub length: u32,
}

/// Typed residency key for lazily computed live side-index state (Pass K §2, K-09, K-10).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct LiveSlot {
    pub database: String,
    pub table: String,
    pub live_generation: u64,
    pub kind: String,
    pub declaration_generation: u64,
}

/// A resident value held in a buffer pool; it retains the reservation `admit` gave for it.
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

/// A residency key family: each [`Cached`] type is one family, and every slot is keyed by its
/// family as well as its position, so a key of family `T` can only ever hold a `T` (Pass K §2, K-26).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Family(TypeId);

impl Family {
    pub fn of<T: Cached>() -> Self {
        Self(TypeId::of::<T>())
    }
}

/// Slot key in the shared LRU for an object-scoped entry.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum Slot {
    Object(Family),
    View { family: Family, view: ViewKey },
    Page { family: Family, kind: u16, offset: u64, length: u32 },
}

impl Slot {
    fn page<T: Cached>(key: &DecodedPageKey) -> Self {
        Self::Page {
            family: Family::of::<T>(),
            kind: key.kind,
            offset: key.offset,
            length: key.length,
        }
    }
}

#[derive(Clone, PartialEq, Eq, Hash)]
enum EntryKey {
    Object { key: ObjectKey, slot: Slot },
    Live { family: Family, slot: LiveSlot },
}

type ResidentValue = Arc<dyn Cached + Send + Sync>;

struct BudgetEntry {
    value: ResidentValue,
    _overhead: Option<Arc<MemoryReservation>>,
}

impl BudgetEntry {
    fn is_idle(&self) -> bool {
        Arc::strong_count(&self.value) == 1 && !self.value.in_use()
    }
}

/// The value of a slot of family `T`. The slot's key carries `T`'s [`Family`], so only a `T` was
/// ever inserted under it; the conversion is the type-erased container giving back what the family
/// fixed, not a probe.
fn typed<T: Cached>(value: ResidentValue) -> Option<Arc<T>> {
    let value: Arc<dyn Any + Send + Sync> = value;
    value.downcast::<T>().ok()
}

struct LruEntry {
    pool: u64,
    key: EntryKey,
    entry: BudgetEntry,
}

const NIL: usize = usize::MAX;
struct Node {
    prev: usize,
    next: usize,
    entry: Option<LruEntry>,
}

/// Every entry of every pool sharing a budget, in one recency list from `head`, used last, to `tail`, used first.
struct Lru {
    index: HashMap<u64, HashMap<ObjectKey, HashMap<Slot, usize>>>,
    live: HashMap<u64, HashMap<(Family, LiveSlot), usize>>,
    nodes: Vec<Node>,
    free: Vec<usize>,
    head: usize,
    tail: usize,
}

impl Lru {
    fn new() -> Self {
        Self {
            index: HashMap::new(),
            live: HashMap::new(),
            nodes: Vec::new(),
            free: Vec::new(),
            head: NIL,
            tail: NIL,
        }
    }

    fn find(&self, pool: u64, key: &ObjectKey, slot: Slot) -> Option<usize> {
        self.index.get(&pool)?.get(key)?.get(&slot).copied()
    }

    fn find_live(&self, pool: u64, family: Family, slot: &LiveSlot) -> Option<usize> {
        self.live.get(&pool)?.get(&(family, slot.clone())).copied()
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
        slot: Slot,
        entry: BudgetEntry,
    ) -> Option<BudgetEntry> {
        if let Some(node) = self.find(pool, &key, slot) {
            self.touch(node);
            return self.nodes[node]
                .entry
                .as_mut()
                .map(|existing| std::mem::replace(&mut existing.entry, entry));
        }
        let node = Node {
            prev: NIL,
            next: NIL,
            entry: Some(LruEntry {
                pool,
                key: EntryKey::Object { key: key.clone(), slot },
                entry,
            }),
        };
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

    fn insert_live(
        &mut self,
        pool: u64,
        family: Family,
        slot: LiveSlot,
        entry: BudgetEntry,
    ) -> Option<BudgetEntry> {
        if let Some(node) = self.find_live(pool, family, &slot) {
            self.touch(node);
            return self.nodes[node]
                .entry
                .as_mut()
                .map(|existing| std::mem::replace(&mut existing.entry, entry));
        }
        let node = Node {
            prev: NIL,
            next: NIL,
            entry: Some(LruEntry {
                pool,
                key: EntryKey::Live { family, slot: slot.clone() },
                entry,
            }),
        };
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
        self.live.entry(pool).or_default().insert((family, slot), index);
        self.push_front(index);
        None
    }

    fn remove(&mut self, node: usize) -> Option<BudgetEntry> {
        let LruEntry { pool, key, entry } = self.nodes[node].entry.take()?;
        self.unlink(node);
        self.free.push(node);
        match key {
            EntryKey::Object { key, slot } => {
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
            }
            EntryKey::Live { family, slot } => {
                if let Some(slots) = self.live.get_mut(&pool) {
                    slots.remove(&(family, slot));
                    if slots.is_empty() {
                        self.live.remove(&pool);
                    }
                }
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

    fn remove_live(&mut self, pool: u64, database: &str, table: &str) -> Vec<BudgetEntry> {
        let nodes: Vec<_> = self
            .live
            .get(&pool)
            .into_iter()
            .flat_map(|slots| {
                slots
                    .iter()
                    .filter(|((_, slot), _)| slot.database == database && slot.table == table)
                    .map(|(_, &node)| node)
            })
            .collect();
        nodes.into_iter().filter_map(|node| self.remove(node)).collect()
    }

    fn remove_pool(&mut self, pool: u64) -> Vec<BudgetEntry> {
        let mut nodes: Vec<usize> = self
            .index
            .get(&pool)
            .into_iter()
            .flat_map(|files| files.values().flat_map(|slots| slots.values().copied()))
            .collect();
        if let Some(live) = self.live.get(&pool) {
            nodes.extend(live.values().copied());
        }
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

    /// Reserves `bytes` in `scope`, evicting idle LRU entries across all pools sharing this budget.
    pub fn reserve_in(&self, scope: &Arc<MemoryBudget>, bytes: usize) -> Result<Arc<MemoryReservation>> {
        // A request no eviction could make fit evicts nothing.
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

    /// Looks up and touches a whole-object slot of family `T`.
    pub fn get_object<T: Cached>(&self, pool: u64, key: &ObjectKey) -> Option<Arc<T>> {
        let value = {
            let mut lru = self.lru.lock();
            let node = lru.find(pool, key, Slot::Object(Family::of::<T>()))?;
            lru.touch(node);
            Arc::clone(&lru.value(node)?.value)
        };
        typed(value)
    }

    /// Looks up a whole-object slot of family `T` without touching its LRU recency.
    pub fn peek_object<T: Cached>(&self, pool: u64, key: &ObjectKey) -> Option<Arc<T>> {
        let value = {
            let lru = self.lru.lock();
            let node = lru.find(pool, key, Slot::Object(Family::of::<T>()))?;
            Arc::clone(&lru.value(node)?.value)
        };
        typed(value)
    }

    /// Returns the existing whole-object entry of family `T` or creates and inserts one under the
    /// same lock, optionally charging `metadata_bytes` to `metadata` (evicting one idle object
    /// entry in `pool` on pressure).
    pub fn get_or_create_object<T: Cached>(
        &self,
        pool: u64,
        key: &ObjectKey,
        metadata: Option<(&Arc<MemoryBudget>, usize)>,
        create: impl FnOnce(Option<Arc<MemoryReservation>>) -> Arc<T>,
    ) -> Result<Arc<T>> {
        let slot = Slot::Object(Family::of::<T>());
        let mut lru = self.lru.lock();
        if let Some(node) = lru.find(pool, key, slot) {
            lru.touch(node);
            if let Some(existing) = lru.value(node).and_then(|entry| typed::<T>(Arc::clone(&entry.value))) {
                return Ok(existing);
            }
        }
        let reservation = metadata
            .map(|(memory, bytes)| {
                memory
                    .reserve(bytes)
                    .or_else(|error| {
                        match lru.evict(|entry| {
                            entry.pool == pool
                                && matches!(entry.key, EntryKey::Object { slot: Slot::Object(_), .. })
                                && entry.entry.is_idle()
                        }) {
                            Some(evicted) => {
                                drop(evicted);
                                memory.reserve(bytes)
                            }
                            None => Err(error),
                        }
                    })
                    .map_err(|_| Error::MemoryLimit {
                        requested: bytes,
                        limit: memory.limit_bytes(),
                        retained: memory.used_bytes(),
                    })
            })
            .transpose()?;
        let entry = create(reservation);
        let replaced = lru.insert(
            pool,
            key.clone(),
            slot,
            BudgetEntry {
                value: Arc::clone(&entry) as ResidentValue,
                _overhead: None,
            },
        );
        drop(lru);
        drop(replaced);
        Ok(entry)
    }

    /// Removes the whole-object slot of family `T` if `predicate(value, sole_owner)` holds; drops
    /// the removed entry outside the lock.
    pub fn remove_object_if<T: Cached>(
        &self,
        pool: u64,
        key: &ObjectKey,
        predicate: impl FnOnce(&T, bool) -> bool,
    ) -> bool {
        let removed = {
            let mut lru = self.lru.lock();
            match lru.find(pool, key, Slot::Object(Family::of::<T>())) {
                Some(node) => {
                    let remove = lru.value(node).is_some_and(|entry| {
                        let sole = Arc::strong_count(&entry.value) == 1;
                        let any: &(dyn Any + Send + Sync) = entry.value.as_ref();
                        any.downcast_ref::<T>().is_some_and(|value| predicate(value, sole))
                    });
                    if remove { lru.remove(node) } else { None }
                }
                None => None,
            }
        };
        let existed = removed.is_some();
        drop(removed);
        existed
    }

    /// Inserts or replaces a decoded view of family `T`, dropping any replaced value outside the lock.
    pub fn insert_view<T: Cached>(
        &self,
        pool: u64,
        key: ObjectKey,
        view: ViewKey,
        value: Arc<T>,
        overhead: Option<Arc<MemoryReservation>>,
    ) {
        let slot = Slot::View { family: Family::of::<T>(), view };
        let replaced = self.lru.lock().insert(
            pool,
            key,
            slot,
            BudgetEntry { value: value as ResidentValue, _overhead: overhead },
        );
        drop(replaced);
    }

    /// Looks up and touches a decoded view of family `T`.
    pub fn get_view<T: Cached>(&self, pool: u64, key: &ObjectKey, view: ViewKey) -> Option<Arc<T>> {
        let slot = Slot::View { family: Family::of::<T>(), view };
        let value = {
            let mut lru = self.lru.lock();
            let node = lru.find(pool, key, slot)?;
            lru.touch(node);
            Arc::clone(&lru.value(node)?.value)
        };
        typed(value)
    }

    /// Inserts or replaces a decoded page of family `T`, dropping any replaced value outside the lock.
    pub fn insert_page<T: Cached>(
        &self,
        pool: u64,
        key: &DecodedPageKey,
        value: Arc<T>,
        overhead: Option<Arc<MemoryReservation>>,
    ) {
        let replaced = self.lru.lock().insert(
            pool,
            key.object.clone(),
            Slot::page::<T>(key),
            BudgetEntry { value: value as ResidentValue, _overhead: overhead },
        );
        drop(replaced);
    }

    /// Looks up and touches a decoded page of family `T`.
    pub fn get_page<T: Cached>(&self, pool: u64, key: &DecodedPageKey) -> Option<Arc<T>> {
        let value = {
            let mut lru = self.lru.lock();
            let node = lru.find(pool, &key.object, Slot::page::<T>(key))?;
            lru.touch(node);
            Arc::clone(&lru.value(node)?.value)
        };
        typed(value)
    }

    /// Inserts or replaces live side-index state of family `T`.
    pub fn insert_live<T: Cached>(
        &self,
        pool: u64,
        slot: LiveSlot,
        value: Arc<T>,
        overhead: Option<Arc<MemoryReservation>>,
    ) {
        let replaced = self.lru.lock().insert_live(
            pool,
            Family::of::<T>(),
            slot,
            BudgetEntry { value: value as ResidentValue, _overhead: overhead },
        );
        drop(replaced);
    }

    /// Looks up and touches resident live side-index state of family `T`.
    pub fn get_live<T: Cached>(&self, pool: u64, slot: &LiveSlot) -> Option<Arc<T>> {
        let value = {
            let mut lru = self.lru.lock();
            let node = lru.find_live(pool, Family::of::<T>(), slot)?;
            lru.touch(node);
            Arc::clone(&lru.value(node)?.value)
        };
        typed(value)
    }

    /// Finds the highest-generation resident live state of family `T` strictly below `below_generation`.
    pub fn nearest_live_predecessor<T: Cached>(
        &self,
        pool: u64,
        database: &str,
        table: &str,
        kind: &str,
        declaration_generation: u64,
        below_generation: u64,
    ) -> Option<(u64, Arc<T>)> {
        let family = Family::of::<T>();
        let (generation, value) = {
            let mut lru = self.lru.lock();
            let best = lru
                .live
                .get(&pool)?
                .iter()
                .filter(|((held, slot), _)| {
                    *held == family
                        && slot.database == database
                        && slot.table == table
                        && slot.kind == kind
                        && slot.declaration_generation == declaration_generation
                        && slot.live_generation < below_generation
                })
                .max_by_key(|((_, slot), _)| slot.live_generation)
                .map(|((_, slot), &node)| (slot.live_generation, node))?;
            lru.touch(best.1);
            (best.0, Arc::clone(&lru.value(best.1)?.value))
        };
        Some((generation, typed(value)?))
    }

    /// Drops every cached object, view, and page for `(pool, key)`.
    pub fn remove_key(&self, pool: u64, key: &ObjectKey) {
        let removed = self.lru.lock().remove_key(pool, key);
        drop(removed);
    }

    /// Drops all resident live side-index state for `(pool, database, table)`.
    pub fn remove_live(&self, pool: u64, database: &str, table: &str) {
        let removed = self.lru.lock().remove_live(pool, database, table);
        drop(removed);
    }

    /// Drops every cached entry belonging to `pool`.
    pub fn remove_pool(&self, pool: u64) {
        let removed = self.lru.lock().remove_pool(pool);
        drop(removed);
    }
}

/// Overhead estimate for one view or page entry in the LRU.
pub fn view_overhead(key: &ObjectKey) -> usize {
    key.as_str()
        .len()
        .saturating_mul(2)
        .saturating_add(2 * std::mem::size_of::<Node>() + 256)
}

/// Overhead estimate for one live-slot entry in the LRU.
pub fn live_overhead(slot: &LiveSlot) -> usize {
    (slot.database.len() + slot.table.len() + slot.kind.len())
        .saturating_mul(2)
        .saturating_add(2 * std::mem::size_of::<Node>() + 256)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};

    struct FamilyA {
        _charge: Arc<MemoryReservation>,
        tag: u32,
    }
    impl Cached for FamilyA {}

    struct FamilyB {
        _charge: Arc<MemoryReservation>,
        tag: &'static str,
    }
    impl Cached for FamilyB {}

    #[test]
    fn typed_families_pages_and_live_predecessors_share_one_lru_budget() {
        let det = DeterministicEffects::new(Seed(7), FaultPlan::empty()).unwrap();
        let budget = CacheBudget::new(4096, Arc::clone(det.effects().monotonic()));
        let key = ObjectKey::new("obj/pages").unwrap();
        let view = ViewKey::new(1, 0);

        let a_charge = budget.reserve_in(budget.memory(), 1000).unwrap();
        let b_charge = budget.reserve_in(budget.memory(), 1000).unwrap();
        budget.insert_view(0, key.clone(), view, Arc::new(FamilyA { _charge: a_charge, tag: 11 }), None);
        budget.insert_view(0, key.clone(), view, Arc::new(FamilyB { _charge: b_charge, tag: "b" }), None);
        assert_eq!(budget.get_view::<FamilyA>(0, &key, view).unwrap().tag, 11);
        assert_eq!(budget.get_view::<FamilyB>(0, &key, view).unwrap().tag, "b");

        let page = DecodedPageKey { kind: 2, object: key.clone(), offset: 64, length: 128 };
        let p_charge = budget.reserve_in(budget.memory(), 500).unwrap();
        budget.insert_page(0, &page, Arc::new(FamilyA { _charge: p_charge, tag: 99 }), None);
        assert_eq!(budget.get_page::<FamilyA>(0, &page).unwrap().tag, 99);
        assert!(budget.get_page::<FamilyB>(0, &page).is_none());

        let slot = |generation: u64| LiveSlot {
            database: "xtdb".into(),
            table: "public.docs".into(),
            live_generation: generation,
            kind: "search".into(),
            declaration_generation: 3,
        };
        let l1 = budget.reserve_in(budget.memory(), 400).unwrap();
        let l5 = budget.reserve_in(budget.memory(), 400).unwrap();
        budget.insert_live(0, slot(1), Arc::new(FamilyA { _charge: l1, tag: 1 }), None);
        budget.insert_live(0, slot(5), Arc::new(FamilyA { _charge: l5, tag: 5 }), None);
        let (found_gen, pred) = budget.nearest_live_predecessor::<FamilyA>(0, "xtdb", "public.docs", "search", 3, 6).unwrap();
        assert_eq!((found_gen, pred.tag), (5, 5));
        assert!(budget.nearest_live_predecessor::<FamilyB>(0, "xtdb", "public.docs", "search", 3, 6).is_none());
        drop(pred);

        // Exceeding remaining capacity evicts the oldest idle entry (FamilyA view).
        let _big = budget.charge_plaintext(1500).unwrap();
        assert!(budget.get_view::<FamilyA>(0, &key, view).is_none());

        budget.remove_pool(0);
        assert!(budget.get_page::<FamilyA>(0, &page).is_none());
        assert!(budget.get_live::<FamilyA>(0, &slot(5)).is_none());
    }
}
