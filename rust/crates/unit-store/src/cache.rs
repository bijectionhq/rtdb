use crate::object_store::reserve_read;
use rtdb_store::ObservedRead;
use rtdb_store::ObjectRead;
use rtdb_store::FrameRange;
use rtdb_blob::{error::Error, key::ObjectKey, error::Result};
use crate::{ObjectStore, ReadPriority, object_store::{ReadReservation, RetainedBytes, ObjectReadAllocation, ScanRange, ScanRead}};
use futures::{StreamExt, stream::BoxStream};
use parking_lot::Mutex;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_effects::Monotonic;
use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::ops::Range;
use std::sync::{Arc, atomic::{AtomicU64, Ordering}};

pub use rtdb_read_tiers::cache::{Cached, ViewKey};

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

/// The node's unified residency Monitor over object bytes, decoded pages, decoded views, and live side-index state.
pub type Residency = BufferPool;

/// A residency key family: each [`Cached`] type is one family, and every decoded slot is keyed by its family as
/// well as its position, so a key of family `T` can only ever hold a `T` (Pass K §2, K-26).
/// Two families decoded from the same object position are two entries, never a type mismatch.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct Family(TypeId);

impl Family {
    fn of<T: Cached>() -> Self { Self(TypeId::of::<T>()) }
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum Slot {
    Object,
    View { family: Family, view: ViewKey },
    Page { family: Family, kind: u16, offset: u64, length: u32 },
}

impl Slot {
    fn page<T: Cached>(key: &DecodedPageKey) -> Self {
        Self::Page { family: Family::of::<T>(), kind: key.kind, offset: key.offset, length: key.length }
    }
}

#[derive(Clone, PartialEq, Eq, Hash)]
enum EntryKey {
    Object { key: ObjectKey, slot: Slot },
    Live { family: Family, slot: LiveSlot },
}

#[derive(Clone, PartialEq, Eq, Hash)]
enum FlightKey {
    Page(Family, DecodedPageKey),
    Live(Family, LiveSlot),
}

/// A resident decoded value. Its eviction test runs through `Cached` itself, so the pool never inspects its type.
type ResidentValue = Arc<dyn Cached + Send + Sync>;

enum Value {
    Object(Arc<CacheEntry>),
    Decoded { value: ResidentValue, _overhead: Arc<MemoryReservation> },
}

impl Value {
    /// Whether evicting this entry releases its bytes without interrupting a load.
    fn idle(&self) -> bool {
        match self {
            Self::Object(entry) => Arc::strong_count(entry) == 1
                && entry.allocation.try_lock().is_ok_and(|slot| slot.as_ref().is_none_or(|allocation| Arc::strong_count(allocation) == 1)),
            Self::Decoded { value, .. } => Arc::strong_count(value) == 1 && !value.in_use(),
        }
    }

    fn decoded(&self) -> Option<ResidentValue> {
        match self { Self::Decoded { value, .. } => Some(Arc::clone(value)), Self::Object(_) => None }
    }
}

/// The value of a slot of family `T`. The slot's key carries `T`'s [`Family`], so only a `T` was ever inserted
/// under it; the conversion is the type-erased container giving back what the family fixed, not a probe.
fn typed<T: Cached>(value: ResidentValue) -> Option<Arc<T>> {
    let value: Arc<dyn Any + Send + Sync> = value;
    value.downcast::<T>().ok()
}

struct Entry { pool: u64, key: EntryKey, value: Value }

const NIL: usize = usize::MAX;
struct Node { prev: usize, next: usize, entry: Option<Entry> }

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
        Self { index: HashMap::new(), live: HashMap::new(), nodes: Vec::new(), free: Vec::new(), head: NIL, tail: NIL }
    }

    fn find(&self, pool: u64, key: &ObjectKey, slot: Slot) -> Option<usize> {
        self.index.get(&pool)?.get(key)?.get(&slot).copied()
    }

    fn find_live(&self, pool: u64, family: Family, slot: &LiveSlot) -> Option<usize> {
        self.live.get(&pool)?.get(&(family, slot.clone())).copied()
    }

    fn value(&self, node: usize) -> Option<&Value> { self.nodes[node].entry.as_ref().map(|entry| &entry.value) }

    fn unlink(&mut self, node: usize) {
        let (prev, next) = (self.nodes[node].prev, self.nodes[node].next);
        if prev == NIL { self.head = next; } else { self.nodes[prev].next = next; }
        if next == NIL { self.tail = prev; } else { self.nodes[next].prev = prev; }
    }

    fn push_front(&mut self, node: usize) {
        self.nodes[node].prev = NIL;
        self.nodes[node].next = self.head;
        if self.head == NIL { self.tail = node; } else { self.nodes[self.head].prev = node; }
        self.head = node;
    }

    fn touch(&mut self, node: usize) {
        if self.head != node { self.unlink(node); self.push_front(node); }
    }

    /// Returns the value this one replaces, for the caller to drop once it has released the lock.
    fn insert(&mut self, pool: u64, key: &ObjectKey, slot: Slot, value: Value) -> Option<Value> {
        if let Some(node) = self.find(pool, key, slot) {
            self.touch(node);
            return self.nodes[node].entry.as_mut().map(|entry| std::mem::replace(&mut entry.value, value));
        }
        let node = Node { prev: NIL, next: NIL, entry: Some(Entry { pool, key: EntryKey::Object { key: key.clone(), slot }, value }) };
        let index = match self.free.pop() {
            Some(index) => { self.nodes[index] = node; index }
            None => { self.nodes.push(node); self.nodes.len() - 1 }
        };
        self.index.entry(pool).or_default().entry(key.clone()).or_default().insert(slot, index);
        self.push_front(index);
        None
    }

    fn insert_live(&mut self, pool: u64, family: Family, slot: LiveSlot, value: Value) -> Option<Value> {
        if let Some(node) = self.find_live(pool, family, &slot) {
            self.touch(node);
            return self.nodes[node].entry.as_mut().map(|entry| std::mem::replace(&mut entry.value, value));
        }
        let node = Node { prev: NIL, next: NIL, entry: Some(Entry { pool, key: EntryKey::Live { family, slot: slot.clone() }, value }) };
        let index = match self.free.pop() {
            Some(index) => { self.nodes[index] = node; index }
            None => { self.nodes.push(node); self.nodes.len() - 1 }
        };
        self.live.entry(pool).or_default().insert((family, slot), index);
        self.push_front(index);
        None
    }

    fn remove(&mut self, node: usize) -> Option<Value> {
        let Entry { pool, key, value } = self.nodes[node].entry.take()?;
        self.unlink(node);
        self.free.push(node);
        match key {
            EntryKey::Object { key, slot } => {
                if let Some(files) = self.index.get_mut(&pool) {
                    if let Some(slots) = files.get_mut(&key) {
                        slots.remove(&slot);
                        if slots.is_empty() { files.remove(&key); }
                    }
                    if files.is_empty() { self.index.remove(&pool); }
                }
            }
            EntryKey::Live { family, slot } => {
                if let Some(slots) = self.live.get_mut(&pool) {
                    slots.remove(&(family, slot));
                    if slots.is_empty() { self.live.remove(&pool); }
                }
            }
        }
        Some(value)
    }

    /// Removes the least recently used entry that `evictable` accepts.
    fn evict(&mut self, evictable: impl Fn(&Entry) -> bool) -> Option<Value> {
        let mut node = self.tail;
        while node != NIL {
            if self.nodes[node].entry.as_ref().is_some_and(&evictable) { return self.remove(node); }
            node = self.nodes[node].prev;
        }
        None
    }

    fn remove_key(&mut self, pool: u64, key: &ObjectKey) -> Vec<Value> {
        let nodes: Vec<_> = self.index.get(&pool).and_then(|files| files.get(key))
            .into_iter().flat_map(|slots| slots.values().copied()).collect();
        nodes.into_iter().filter_map(|node| self.remove(node)).collect()
    }

    fn remove_live(&mut self, pool: u64, database: &str, table: &str) -> Vec<Value> {
        let nodes: Vec<_> = self.live.get(&pool).into_iter().flat_map(|slots| {
            slots.iter().filter(|((_, slot), _)| slot.database == database && slot.table == table).map(|(_, &node)| node)
        }).collect();
        nodes.into_iter().filter_map(|node| self.remove(node)).collect()
    }

    fn remove_pool(&mut self, pool: u64) -> Vec<Value> {
        let mut nodes: Vec<usize> = self.index.get(&pool).into_iter().flat_map(|files| files.values().flat_map(|slots| slots.values().copied())).collect();
        if let Some(live) = self.live.get(&pool) {
            nodes.extend(live.values().copied());
        }
        nodes.into_iter().filter_map(|node| self.remove(node)).collect()
    }
}

/// An allocation ceiling shared by every pool drawing on it, over their objects' bytes and their decoded views alike.
/// A reservation that does not fit evicts the least recently used idle entries of any of those pools until it does.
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
        Arc::new(Self { monotonic, memory, lru: Mutex::new(Lru::new()), pools: AtomicU64::new(0), misses: AtomicU64::new(0), record_batch_requests: AtomicU64::new(0) })
    }
    pub fn retained_bytes(&self) -> usize { self.memory.used_bytes() }
    pub fn limit_bytes(&self) -> usize { self.memory.limit_bytes() }
    /// The reads, since the budget opened, that its pools could not serve from memory.
    pub fn misses(&self) -> u64 { self.misses.load(Ordering::Relaxed) }
    fn missed(&self) { self.misses.fetch_add(1, Ordering::Relaxed); }
    /// Record batches requested, since the budget opened, from any pool on this budget.
    pub fn record_batch_requests(&self) -> u64 { self.record_batch_requests.load(Ordering::Relaxed) }
    pub fn record_batch_requested(&self) { self.record_batch_requests.fetch_add(1, Ordering::Relaxed); }

    fn limit_error(&self, requested: usize) -> Error {
        Error::MemoryLimit { requested, limit: self.limit_bytes(), retained: self.retained_bytes() }
    }

    fn reserve(&self, scope: &Arc<MemoryBudget>, bytes: usize) -> Result<Arc<MemoryReservation>> {
        // A request no eviction could make fit evicts nothing.
        if bytes > self.limit_bytes() { return Err(self.limit_error(bytes)); }
        loop {
            if let Ok(reservation) = scope.reserve(bytes) { return Ok(reservation); }
            let evicted = self.lru.lock().evict(|entry| entry.value.idle());
            match evicted { Some(evicted) => drop(evicted), None => return Err(self.limit_error(bytes)) }
        }
    }
}

#[derive(Clone)]
pub struct CacheLease {
    allocation: Arc<RetainedBytes>,
    range: Range<usize>,
}

impl AsRef<[u8]> for CacheLease {
    fn as_ref(&self) -> &[u8] { self.as_slice() }
}

impl CacheLease {
    pub fn as_slice(&self) -> &[u8] { &self.allocation.as_slice()[self.range.clone()] }
    pub fn is_partial_allocation(&self) -> bool { self.range.len() != self.allocation.len() }

    /// The slice retains the entire allocation and its byte reservation.
    pub fn slice(&self, range: Range<usize>) -> Result<Self> {
        if range.start > range.end || range.end > self.range.len() {
            return Err(Error::InvalidRange {
                key: "cache lease".into(), start: range.start as u64,
                end: range.end as u64, length: self.range.len() as u64,
            });
        }
        Ok(Self { allocation: self.allocation.clone(), range: self.range.start + range.start..self.range.start + range.end })
    }
}

struct CacheEntry {
    allocation: tokio::sync::Mutex<Option<Arc<RetainedBytes>>>,
    _reservation: Option<Arc<MemoryReservation>>,
}

struct EmptyEntryCleanup<'a> {
    pool: &'a BufferPool,
    key: &'a ObjectKey,
    armed: bool,
}

impl Drop for EmptyEntryCleanup<'_> {
    fn drop(&mut self) {
        if !self.armed { return; }
        let mut lru = self.pool.budget.lru.lock();
        let Some(node) = lru.find(self.pool.id, self.key, Slot::Object) else { return };
        let empty = matches!(lru.value(node), Some(Value::Object(entry))
            if Arc::strong_count(entry) == 1 && entry.allocation.try_lock().is_ok_and(|slot| slot.is_none()));
        let removed = if empty { lru.remove(node) } else { None };
        drop(lru);
        drop(removed);
    }
}

fn reserve_from(memory: &Arc<MemoryBudget>, bytes: usize) -> Result<Arc<MemoryReservation>> {
    memory.reserve(bytes).map_err(|_| Error::MemoryLimit { requested: bytes, limit: memory.limit_bytes(), retained: memory.used_bytes() })
}

/// What a view's entry retains beyond the view: its node, two copies of its key and its index slots.
fn view_overhead(key: &ObjectKey) -> usize { key.as_str().len().saturating_mul(2).saturating_add(2 * std::mem::size_of::<Node>() + 256) }

/// What a live slot's entry retains beyond the value: its node, key strings and index slots.
fn live_overhead(slot: &LiveSlot) -> usize {
    (slot.database.len() + slot.table.len() + slot.kind.len())
        .saturating_mul(2)
        .saturating_add(2 * std::mem::size_of::<Node>() + 256)
}

pub struct BufferPool {
    store: Arc<dyn ObjectStore>,
    publication: Option<Arc<dyn crate::provider_publication::ProviderPublication>>,
    shares_reads: bool,
    budget: Arc<CacheBudget>,
    memory: Arc<MemoryBudget>,
    id: u64,
    metadata: Option<Arc<MemoryBudget>>,
    scan_timing: Arc<ScanTiming>,
    inflight: Arc<Mutex<HashMap<FlightKey, Arc<tokio::sync::Mutex<()>>>>>,
    read_ctx: crate::ReadContextSource,
}

struct ScanTiming { latency_micros: AtomicU64, bytes_per_millisecond: AtomicU64 }

impl Default for ScanTiming {
    fn default() -> Self {
        Self { latency_micros: AtomicU64::new(4000), bytes_per_millisecond: AtomicU64::new(32 * 1024) }
    }
}

impl ScanTiming {
    fn observe(&self, len: usize, elapsed: std::time::Duration) {
        let micros = u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX).max(1);
        let (estimate, sample) = if len <= 64 * 1024 {
            (&self.latency_micros, micros.clamp(50, 200_000))
        } else {
            let latency = self.latency_micros.load(Ordering::Relaxed);
            let rate = (len as u64).saturating_mul(1000) / micros.saturating_sub(latency).max(100);
            (&self.bytes_per_millisecond, rate.clamp(1024, 512 * 1024))
        };
        let mut old = estimate.load(Ordering::Relaxed);
        loop {
            let next = (old * 7 + sample) / 8;
            match estimate.compare_exchange_weak(old, next, Ordering::Relaxed, Ordering::Relaxed) {
                Ok(_) => break,
                Err(current) => old = current,
            }
        }
    }

    fn merge_gap(&self) -> u64 {
        let latency = self.latency_micros.load(Ordering::Relaxed);
        let rate = self.bytes_per_millisecond.load(Ordering::Relaxed);
        (latency * rate / 2000).clamp(8192, 256 * 1024)
    }
}

impl BufferPool {
    pub fn monotonic(&self) -> &Arc<dyn Monotonic> { &self.budget.monotonic }

    pub fn new(store: Arc<dyn ObjectStore>, byte_limit: usize, monotonic: Arc<dyn Monotonic>) -> Self {
        Self::with_budget(store, CacheBudget::new(byte_limit, monotonic))
    }

    /// Shares an allocation ceiling across pools; a reservation that does not fit evicts the least recently used idle entries of any of them.
    pub fn with_budget(store: Arc<dyn ObjectStore>, budget: Arc<CacheBudget>) -> Self {
        Self::open(store, budget, None)
    }

    fn open(store: Arc<dyn ObjectStore>, budget: Arc<CacheBudget>, metadata: Option<Arc<MemoryBudget>>) -> Self {
        let id = budget.pools.fetch_add(1, Ordering::Relaxed);
        let memory = budget.memory.scope();
        let shares_reads = store.permits_shared_read_cache();
        Self {
            store,
            publication: None,
            shares_reads,
            budget,
            memory,
            id,
            metadata,
            scan_timing: Arc::new(ScanTiming::default()),
            inflight: Arc::new(Mutex::new(HashMap::new())),
            read_ctx: crate::ReadContextSource::fixed(crate::ReadContext::foreground()),
        }
    }

    /// Returns a view of this pool sharing the same cache budget, coalescing locks and timing
    /// state while binding every backing store read to `ctx` (Pass G §3.2).
    pub fn with_read_context(&self, ctx: &crate::ReadContext) -> Arc<Self> {
        self.with_read_context_source(crate::ReadContextSource::fixed(ctx.clone()))
    }

    /// Returns a view of this pool sharing the same cache state while binding every backing store
    /// read to `source` (Pass G §3.2).
    pub fn with_read_context_source(&self, source: crate::ReadContextSource) -> Arc<Self> {
        let read_ctx = self.read_ctx.overlay(&source);
        let store = crate::with_read_context_source(&self.store, &source);
        Arc::new(Self {
            store,
            publication: self.publication.clone(),
            shares_reads: self.shares_reads,
            budget: Arc::clone(&self.budget),
            memory: Arc::clone(&self.memory),
            id: self.id,
            metadata: self.metadata.clone(),
            scan_timing: Arc::clone(&self.scan_timing),
            inflight: Arc::clone(&self.inflight),
            read_ctx,
        })
    }

    /// Whether `other` is the same logical buffer pool (including context-bound views of it).
    pub fn same_pool(&self, other: &Self) -> bool {
        self.id == other.id && Arc::ptr_eq(&self.budget, &other.budget)
    }

    /// Charges the bookkeeping of retained objects to `metadata`, and their bytes and every view to `budget`.
    /// If an object's admission fails, the pool can reclaim one of its idle objects and retry.
    /// If admission still fails, `get` returns `Error::MemoryLimit` before reaching object storage.
    pub fn with_metadata_budget(store: Arc<dyn ObjectStore>, budget: Arc<CacheBudget>, metadata: Arc<MemoryBudget>) -> Self {
        Self::open(store, budget, Some(metadata))
    }

    /// The reader's prepaid metadata allocation for a scoped cache.
    pub fn prepaid_metadata_budget(&self) -> Option<&Arc<MemoryBudget>> {
        self.metadata.as_ref().filter(|memory| memory.is_prepaid())
    }

    pub fn retained_bytes(&self) -> usize { self.budget.retained_bytes() }
    pub fn budget(&self) -> &Arc<CacheBudget> { &self.budget }
    /// Records a record-batch lookup against this pool's cache budget, upstream's `record-batch-requests`.
    pub fn record_batch_requested(&self) { self.budget.record_batch_requested(); }
    pub fn scan_merge_gap(&self) -> u64 { self.scan_timing.merge_gap() }
    pub fn scan_byte_limit(&self) -> usize { self.memory.limit_bytes() }

    /// Bytes charged to this pool, including decoded views and outstanding read leases.
    pub fn pool_retained_bytes(&self) -> usize { self.memory.used_bytes() }

    pub fn with_provider_publication(mut self, publication: Arc<dyn crate::provider_publication::ProviderPublication>) -> Self {
        self.publication = Some(publication);
        self
    }

    pub fn serves_version(&self, key: &ObjectKey, version: &rtdb_value::position::PhysicalObjectVersion) -> bool {
        self.publication.as_ref().and_then(|provider| provider.s3_publication_address(key))
            .is_some_and(|(namespace, path)| version.namespace == namespace && version.key == path)
    }

    pub fn object_store(&self) -> &Arc<dyn ObjectStore> { &self.store }
    /// Whether this pool keeps what it reads for later reads, as its store permits.
    pub fn shares_reads(&self) -> bool { self.shares_reads }

    fn reserve(&self, bytes: usize) -> Result<Arc<MemoryReservation>> {
        self.budget.reserve(&self.memory, bytes)
    }

    /// Drops the object's bytes, decoded views and disk copy from this pool's caches. Outstanding leases keep their bytes.
    pub async fn invalidate(&self, key: &ObjectKey) -> Result<()> {
        let removed = self.budget.lru.lock().remove_key(self.id, key);
        drop(removed);
        self.store.forget(key).await
    }

    /// An evicted object remains charged while a caller retains any slice of its lease.
    pub fn evict(&self, key: &ObjectKey) -> bool {
        let mut lru = self.budget.lru.lock();
        let Some(node) = lru.find(self.id, key, Slot::Object) else { return false };
        if !matches!(lru.value(node), Some(Value::Object(entry)) if Arc::strong_count(entry) == 1) { return false; }
        let removed = lru.remove(node);
        drop(lru);
        drop(removed);
        true
    }

    fn held(&self, key: &ObjectKey) -> Option<Arc<CacheEntry>> {
        let mut lru = self.budget.lru.lock();
        let node = lru.find(self.id, key, Slot::Object)?;
        lru.touch(node);
        match lru.value(node) { Some(Value::Object(entry)) => Some(Arc::clone(entry)), _ => None }
    }

    fn entry(&self, key: &ObjectKey) -> Result<Arc<CacheEntry>> {
        let mut lru = self.budget.lru.lock();
        if let Some(node) = lru.find(self.id, key, Slot::Object) {
            lru.touch(node);
            if let Some(Value::Object(entry)) = lru.value(node) { return Ok(Arc::clone(entry)); }
        }

        let reservation = self.metadata.as_ref().map(|memory| {
            let bytes = key.as_str().len().checked_add(std::mem::size_of::<CacheEntry>() + 1024)
                .ok_or_else(|| Error::Task("Cache entry metadata allocation exceeds range".into()))?;
            memory.reserve(bytes).or_else(|error| {
                let pool = self.id;
                match lru.evict(|entry| entry.pool == pool && matches!(entry.key, EntryKey::Object { slot: Slot::Object, .. }) && entry.value.idle()) {
                    Some(evicted) => { drop(evicted); memory.reserve(bytes) }
                    None => Err(error),
                }
            }).map_err(|_| Error::MemoryLimit { requested: bytes, limit: memory.limit_bytes(), retained: memory.used_bytes() })
        }).transpose()?;
        let entry = Arc::new(CacheEntry { allocation: tokio::sync::Mutex::new(None), _reservation: reservation });
        let replaced = lru.insert(self.id, key, Slot::Object, Value::Object(Arc::clone(&entry)));
        drop(lru);
        drop(replaced);
        Ok(entry)
    }

    fn held_range(&self, key: &ObjectKey, range: &Range<u64>) -> Option<CacheLease> {
        let entry = self.held(key)?;
        let slot = entry.allocation.try_lock().ok()?;
        let allocation = slot.as_ref()?;
        let (start, end) = (usize::try_from(range.start).ok()?, usize::try_from(range.end).ok()?);
        (start <= end && end <= allocation.len()).then(|| CacheLease { allocation: allocation.clone(), range: start..end })
    }

    async fn fetch(&self, key: &ObjectKey, range: Range<u64>, reserve: impl Fn(usize) -> Result<Arc<MemoryReservation>>) -> Result<CacheLease> {
        let length = range.end.checked_sub(range.start).and_then(|length| usize::try_from(length).ok())
            .ok_or_else(|| Error::Task("Object range is inverted or exceeds addressable memory".into()))?;
        let allocation = self.store.scan_range_allocation(key, length)?;
        let reservation = reserve_read(length, allocation, reserve)?;
        self.budget.missed();
        let allocation = Arc::new(self.store.get_reserved_range(key, range, reservation).await?);
        Ok(CacheLease { allocation, range: 0..length })
    }

    /// `range` of an object: a slice of the object where the pool holds all of it, and otherwise those bytes alone,
    /// fetched and charged to the pool's budget for as long as the lease lives, but not kept.
    pub async fn get_range(&self, key: &ObjectKey, range: Range<u64>) -> Result<CacheLease> {
        if let Some(lease) = self.held_range(key, &range) { return Ok(lease); }
        self.fetch(key, range, |length| self.reserve(length)).await
    }

    /// As `get_range`, charging the bytes to `fallback` where the pool's budget cannot hold them.
    pub async fn get_range_or(&self, key: &ObjectKey, range: Range<u64>, fallback: &Arc<MemoryBudget>) -> Result<CacheLease> {
        if let Some(lease) = self.held_range(key, &range) { return Ok(lease); }
        self.fetch(key, range, |length| self.reserve(length).or_else(|_| reserve_from(fallback, length))).await
    }

    pub async fn scan_length(&self, key: &ObjectKey) -> Result<u64> {
        if let Some(entry) = self.held(key) {
            if let Some(allocation) = entry.allocation.lock().await.as_ref() { return Ok(allocation.len() as u64); }
        }
        Ok(self.store.head(key).await?.size)
    }

    pub async fn scan_range(&self, key: &ObjectKey, range: Range<u64>, fallback: &Arc<MemoryBudget>) -> Result<CacheLease> {
        self.fetch_scan_range(key, range, |length| self.reserve(length).or_else(|_| reserve_from(fallback, length))).await
    }

    pub async fn scan_range_with_length(
        &self, key: &ObjectKey, object_length: u64, range: Range<u64>, fallback: &Arc<MemoryBudget>,
    ) -> Result<CacheLease> {
        self.scan_known_range(key, object_length, None, range, ReadPriority::Interactive, fallback).await
    }

    pub fn versioned_view_key(&self, key: &ObjectKey, version: &rtdb_value::position::PhysicalObjectVersion) -> Result<ObjectKey> {
        use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
        const VERSIONED_KEYS: &str = "~rtdb-versioned";
        let scope = URL_SAFE_NO_PAD.encode(key.as_str());
        let encoded = serde_json::to_vec(version).map_err(|error| Error::Task(error.to_string()))?;
        let identity = URL_SAFE_NO_PAD.encode(ring::digest::digest(&ring::digest::SHA256, &encoded));
        ObjectKey::new(format!("{VERSIONED_KEYS}/{scope}/{identity}"))
    }

    pub async fn scan_versioned_range(
        &self, key: &ObjectKey, version: &rtdb_value::position::PhysicalObjectVersion, object_length: u64,
        range: Range<u64>, fallback: &Arc<MemoryBudget>,
    ) -> Result<CacheLease> {
        self.scan_known_range(key, object_length, Some(version), range, ReadPriority::Interactive, fallback).await
    }

    pub async fn scan_frame(
        &self, key: &ObjectKey, length: u64, version: Option<&rtdb_value::position::PhysicalObjectVersion>,
        frame: FrameRange, priority: ReadPriority, fallback: &Arc<MemoryBudget>,
    ) -> Result<CacheLease> {
        self.read_scan_range(key, length, version, frame.range, Some(frame.digest), priority, fallback).await
    }

    pub async fn scan_known_range(&self, key: &ObjectKey, length: u64, version: Option<&rtdb_value::position::PhysicalObjectVersion>,
        range: Range<u64>, priority: ReadPriority, fallback: &Arc<MemoryBudget>) -> Result<CacheLease> {
        self.read_scan_range(key, length, version, range, None, priority, fallback).await
    }

    async fn read_scan_range(&self, key: &ObjectKey, length: u64, version: Option<&rtdb_value::position::PhysicalObjectVersion>,
        range: Range<u64>, digest: Option<[u8; 32]>, priority: ReadPriority, fallback: &Arc<MemoryBudget>) -> Result<CacheLease> {
        if range.start > range.end || range.end > length {
            return Err(Error::InvalidRange { key: key.to_string(), start: range.start, end: range.end, length });
        }
        if version.is_none() && let Some(lease) = self.held_range(key, &range) { return Ok(lease); }
        let started = self.budget.monotonic.now();
        let lease = self.scan_ranges_at_priority(key, length, version, [(range, digest)], priority, fallback)?.next().await
            .ok_or_else(|| Error::Task("scan returned no range".into()))??;
        self.scan_timing.observe(lease.as_slice().len(), self.budget.monotonic.now().saturating_duration_since(started));
        Ok(lease)
    }

    pub fn scan_frames(&self, key: &ObjectKey, length: u64, version: Option<&rtdb_value::position::PhysicalObjectVersion>,
        frames: impl IntoIterator<Item = FrameRange>, fallback: &Arc<MemoryBudget>) -> Result<BoxStream<'static, Result<CacheLease>>> {
        let ranges = frames.into_iter().map(|frame| (frame.range, Some(frame.digest)));
        self.scan_ranges_at_priority(key, length, version, ranges, ReadPriority::Scan, fallback)
    }

    pub fn scan_ranges(&self, key: &ObjectKey, length: u64, version: Option<&rtdb_value::position::PhysicalObjectVersion>,
        ranges: impl IntoIterator<Item = Range<u64>>, fallback: &Arc<MemoryBudget>) -> Result<BoxStream<'static, Result<CacheLease>>> {
        let ranges = ranges.into_iter().map(|range| (range, None));
        self.scan_ranges_at_priority(key, length, version, ranges, ReadPriority::Scan, fallback)
    }

    fn scan_ranges_at_priority(&self, key: &ObjectKey, length: u64, version: Option<&rtdb_value::position::PhysicalObjectVersion>,
        ranges: impl IntoIterator<Item = (Range<u64>, Option<[u8; 32]>)>, priority: ReadPriority, fallback: &Arc<MemoryBudget>)
        -> Result<BoxStream<'static, Result<CacheLease>>> {
        let ranges = ranges.into_iter().map(|(range, digest)| {
            if range.start > range.end || range.end > length {
                return Err(Error::InvalidRange { key: key.to_string(), start: range.start, end: range.end, length });
            }
            let bytes = usize::try_from(range.end - range.start)
                .map_err(|_| Error::Task("scan range exceeds addressable memory".into()))?;
            let allocation = self.store.scan_range_allocation(key, bytes)?;
            let reservation = reserve_read(bytes, allocation, |bytes| self.reserve(bytes).or_else(|_| reserve_from(fallback, bytes)))?;
            Ok(ScanRange { range, reservation, digest })
        }).collect::<Result<Vec<_>>>()?;
        let read = ScanRead { priority, key: key.clone(), length, version: version.cloned(), ranges, query_memory: Some(Arc::clone(fallback)) };
        let budget = Arc::clone(&self.budget);
        Ok(Arc::clone(&self.store).get_reserved_scan_ranges(read).map(move |result| {
            budget.missed();
            result.map(|bytes| CacheLease { range: 0..bytes.len(), allocation: Arc::new(bytes) })
        }).boxed())
    }

    /// Fetches a range without populating the disk cache with the whole object and charges the shared pool.
    pub async fn get_scan_range(&self, key: &ObjectKey, range: Range<u64>) -> Result<CacheLease> {
        self.fetch_scan_range(key, range, |length| self.reserve(length)).await
    }

    async fn fetch_scan_range(&self, key: &ObjectKey, range: Range<u64>,
        reserve: impl Fn(usize) -> Result<Arc<MemoryReservation>>) -> Result<CacheLease> {
        if let Some(lease) = self.held_range(key, &range) { return Ok(lease); }
        let length = range.end.checked_sub(range.start).and_then(|length| usize::try_from(length).ok())
            .ok_or_else(|| Error::Task("Scan range is inverted or exceeds addressable memory".into()))?;
        let allocation = self.store.scan_range_allocation(key, length)?;
        let reservation = reserve_read(length, allocation, reserve)?;
        self.budget.missed();
        let started = self.budget.monotonic.now();
        let allocation = self.store.get_reserved_scan_range(key, range, reservation).await?;
        self.scan_timing.observe(length, self.budget.monotonic.now().saturating_duration_since(started));
        Ok(CacheLease { allocation: Arc::new(allocation), range: 0..length })
    }

    /// Reads an immutable object of the recorded length without filling the pool on a miss.
    pub async fn get_exact_or(&self, key: &ObjectKey, length: usize, fallback: &Arc<MemoryBudget>) -> Result<CacheLease> {
        let end = u64::try_from(length).map_err(|_| Error::Task("Object size exceeds the storage range".into()))?;
        if let Some(lease) = self.held_range(key, &(0..end))
            && !lease.is_partial_allocation()
        {
            return Ok(lease);
        }
        self.get_fresh_exact_or(key, length, fallback).await
    }

    /// Reopens the persisted immutable object without using a resident pool allocation.
    pub async fn get_fresh_exact_or(&self, key: &ObjectKey, length: usize, fallback: &Arc<MemoryBudget>) -> Result<CacheLease> {
        let reservation = self.reserve_exact_read(key, length, fallback)?;
        self.budget.missed();
        let ctx = reservation.read_context(&self.read_ctx.current());
        let store = crate::with_read_context(&self.store, &ctx);
        let bytes = store.read_object(key, ObjectRead::FreshExact(length)).await?;
        let allocation = Arc::new(reservation.finish(bytes)?);
        Ok(CacheLease { allocation, range: 0..length })
    }

    /// Reopens the recorded publication, checking the provider version on the response that supplies its bytes.
    pub async fn get_published_exact_or(
        &self, key: &ObjectKey, length: usize, publication: Option<&rtdb_value::position::PhysicalObjectVersion>, fallback: &Arc<MemoryBudget>,
    ) -> Result<Option<CacheLease>> {
        let reservation = self.reserve_exact_read(key, length, fallback)?;
        self.budget.missed();
        let ctx = reservation.read_context(&self.read_ctx.current());
        let store = crate::with_read_context(&self.store, &ctx);
        let observed = store.observe_object(key, ObservedRead::Exact(length)).await?;
        if observed.version.as_ref() != publication { return Ok(None); }
        let allocation = Arc::new(reservation.finish(observed.value)?);
        Ok(Some(CacheLease { allocation, range: 0..length }))
    }

    fn reserve_exact_read(&self, key: &ObjectKey, length: usize, fallback: &Arc<MemoryBudget>) -> Result<ReadReservation> {
        let allocation = self.store.exact_object_allocation(key, length)?;
        reserve_read(length, allocation, |bytes| self.reserve(bytes).or_else(|_| reserve_from(fallback, bytes)))
    }

    /// Tries to cache an exact immutable object using only the shared pool's budget.
    pub async fn get_exact_cached_or(&self, key: &ObjectKey, length: usize, fallback: &Arc<MemoryBudget>) -> Result<CacheLease> {
        if !self.shares_reads || length > self.budget.limit_bytes() {
            return self.get_exact_or(key, length, fallback).await;
        }
        let mut cleanup = EmptyEntryCleanup { pool: self, key, armed: true };
        if let Ok(entry) = self.entry(key) {
            let mut slot = entry.allocation.lock().await;
            match slot.as_ref() {
                Some(allocation) if allocation.len() == length => {
                    cleanup.armed = false;
                    return Ok(CacheLease { allocation: allocation.clone(), range: 0..length });
                }
                None => {
                    let allocation = self.store.exact_object_allocation(key, length)?;
                    if let Ok(reservation) = reserve_read(length, allocation, |bytes| self.reserve(bytes)) {
                        self.budget.missed();
                        let ctx = reservation.read_context(&self.read_ctx.current());
                        let store = crate::with_read_context(&self.store, &ctx);
                        let bytes = store.read_object(key, ObjectRead::FreshExact(length)).await?;
                        let allocation = Arc::new(reservation.finish(bytes)?);
                        *slot = Some(allocation.clone());
                        cleanup.armed = false;
                        return Ok(CacheLease { allocation, range: 0..length });
                    }
                }
                Some(_) => (),
            }
        }
        self.get_exact_or(key, length, fallback).await
    }

    async fn fetch_whole(&self, key: &ObjectKey, length: usize, reserve: impl Fn(usize) -> Result<Arc<MemoryReservation>>) -> Result<Arc<RetainedBytes>> {
        let allocation = self.store.whole_object_allocation(key, length)?;
        let reservation = reserve_read(length, allocation, reserve)?;
        self.budget.missed();
        Ok(Arc::new(self.store.get_reserved_object(key, reservation).await?))
    }

    /// As `get`, except that an object the pool cannot admit is read whole under `fallback`, and not kept.
    pub async fn get_or(&self, key: &ObjectKey, fallback: &Arc<MemoryBudget>) -> Result<CacheLease> {
        match self.get(key).await {
            Err(Error::MemoryLimit { .. }) => {
                let size = self.store.head(key).await?.size;
                let size = usize::try_from(size).map_err(|_| self.budget.limit_error(usize::MAX))?;
                let allocation = self.fetch_whole(key, size, |bytes| reserve_from(fallback, bytes)).await?;
                Ok(CacheLease { allocation, range: 0..size })
            }
            fetched => fetched,
        }
    }

    /// Whether the pool holds all of an object, so that a whole read of it costs nothing more.
    pub fn holds(&self, key: &ObjectKey) -> bool {
        let held = {
            let lru = self.budget.lru.lock();
            match lru.find(self.id, key, Slot::Object).and_then(|node| lru.value(node)) { Some(Value::Object(entry)) => Some(Arc::clone(entry)), _ => None }
        };
        held.is_some_and(|entry| entry.allocation.try_lock().is_ok_and(|slot| slot.is_some()))
    }

    /// Concurrent fetches of a key share one load; cancellation releases that caller's wait.
    /// An empty entry is removed when its last fetcher fails or is cancelled.
    pub async fn get(&self, key: &ObjectKey) -> Result<CacheLease> {
        if !self.shares_reads {
            let size = self.store.head(key).await?.size;
            let size = usize::try_from(size).map_err(|_| self.budget.limit_error(usize::MAX))?;
            let allocation = self.fetch_whole(key, size, |bytes| self.reserve(bytes)).await?;
            return Ok(CacheLease { allocation, range: 0..size });
        }
        let mut cleanup = EmptyEntryCleanup { pool: self, key, armed: true };
        let allocation = {
            let entry = self.entry(key)?;
            let mut slot = entry.allocation.lock().await;
            match slot.as_ref() {
                Some(allocation) => allocation.clone(),
                None => {
                    let size = self.store.head(key).await?.size;
                    let size = usize::try_from(size).map_err(|_| self.budget.limit_error(usize::MAX))?;
                    let allocation = self.fetch_whole(key, size, |bytes| self.reserve(bytes)).await?;
                    *slot = Some(allocation.clone());
                    allocation
                }
            }
        };
        cleanup.armed = false;
        let length = allocation.len();
        Ok(CacheLease { allocation, range: 0..length })
    }

    /// Reserves `bytes` from the pool's budget for a view about to be decoded, evicting idle entries to make room.
    /// None where the view would take more than an eighth of the budget, or does not fit once nothing idle is left.
    pub fn admit(&self, bytes: usize) -> Option<Arc<MemoryReservation>> {
        if !self.shares_reads || bytes > self.budget.limit_bytes() / 8 { return None; }
        self.reserve(bytes).ok()
    }

    /// Holds `value` as `view` of the object, in family `T`, in place of any `T` it held there;
    /// false, holding nothing, where its bookkeeping does not fit.
    pub fn insert_view<T: Cached>(&self, key: &ObjectKey, view: ViewKey, value: Arc<T>) -> bool {
        if !self.shares_reads { return false; }
        let Ok(overhead) = self.reserve(view_overhead(key)) else { return false };
        let value = Value::Decoded { value, _overhead: overhead };
        let replaced = self.budget.lru.lock().insert(self.id, key, Slot::View { family: Family::of::<T>(), view }, value);
        drop(replaced);
        true
    }

    /// The `T` held as `view` of the object; a value of another family at the same view is a different entry.
    pub fn view<T: Cached>(&self, key: &ObjectKey, view: ViewKey) -> Option<Arc<T>> {
        typed(self.decoded(key, Slot::View { family: Family::of::<T>(), view })?)
    }

    fn decoded(&self, key: &ObjectKey, slot: Slot) -> Option<ResidentValue> {
        let mut lru = self.budget.lru.lock();
        let node = lru.find(self.id, key, slot)?;
        lru.touch(node);
        lru.value(node)?.decoded()
    }

    fn flight_lock(&self, key: &FlightKey) -> Arc<tokio::sync::Mutex<()>> {
        Arc::clone(self.inflight.lock().entry(key.clone()).or_default())
    }

    fn release_flight_lock(&self, key: &FlightKey, lock: &Arc<tokio::sync::Mutex<()>>) {
        let mut inflight = self.inflight.lock();
        if Arc::strong_count(lock) == 2 && inflight.get(key).is_some_and(|held| Arc::ptr_eq(held, lock)) {
            inflight.remove(key);
        }
    }

    /// Inserts a decoded page into the unified residency LRU under the shared budget.
    pub fn insert_page<T: Cached>(&self, key: &DecodedPageKey, value: Arc<T>) -> bool {
        if !self.shares_reads { return false; }
        let Ok(overhead) = self.reserve(view_overhead(&key.object)) else { return false };
        let value = Value::Decoded { value, _overhead: overhead };
        let replaced = self.budget.lru.lock().insert(self.id, &key.object, Slot::page::<T>(key), value);
        drop(replaced);
        true
    }

    /// Returns a resident decoded page of family `T` and touches it in the shared LRU.
    pub fn page<T: Cached>(&self, key: &DecodedPageKey) -> Option<Arc<T>> {
        typed(self.decoded(&key.object, Slot::page::<T>(key))?)
    }

    /// Single-flight decoded page residency: concurrent callers for the same page share one load.
    pub async fn get_or_load_page<T, E, F, Fut>(&self, key: DecodedPageKey, loader: F) -> std::result::Result<Arc<T>, E>
    where
        T: Cached,
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = std::result::Result<Arc<T>, E>>,
    {
        if let Some(hit) = self.page::<T>(&key) {
            return Ok(hit);
        }
        if !self.shares_reads {
            return loader().await;
        }
        let flight_key = FlightKey::Page(Family::of::<T>(), key.clone());
        let lock = self.flight_lock(&flight_key);
        let outcome = {
            let _guard = lock.lock().await;
            if let Some(hit) = self.page::<T>(&key) {
                Ok(hit)
            } else {
                let loaded = loader().await?;
                let _ = self.insert_page(&key, Arc::clone(&loaded));
                Ok(loaded)
            }
        };
        self.release_flight_lock(&flight_key, &lock);
        outcome
    }

    /// Inserts lazily computed live side-index state into the unified residency LRU (K-09, K-10).
    pub fn insert_live<T: Cached>(&self, slot: LiveSlot, value: Arc<T>) -> bool {
        if !self.shares_reads { return false; }
        let Ok(overhead) = self.reserve(live_overhead(&slot)) else { return false };
        let value = Value::Decoded { value, _overhead: overhead };
        let replaced = self.budget.lru.lock().insert_live(self.id, Family::of::<T>(), slot, value);
        drop(replaced);
        true
    }

    /// Returns resident live side-index state for an exact `(database, table, live_generation, kind, declaration_generation)`.
    pub fn live<T: Cached>(&self, slot: &LiveSlot) -> Option<Arc<T>> {
        let value = {
            let mut lru = self.budget.lru.lock();
            let node = lru.find_live(self.id, Family::of::<T>(), slot)?;
            lru.touch(node);
            lru.value(node)?.decoded()?
        };
        typed(value)
    }

    /// Finds the highest-generation resident live state strictly below `below_generation` for incremental advance (K-09).
    pub fn nearest_live_predecessor<T: Cached>(
        &self,
        database: &str,
        table: &str,
        kind: &str,
        declaration_generation: u64,
        below_generation: u64,
    ) -> Option<(u64, Arc<T>)> {
        let family = Family::of::<T>();
        let (generation, value) = {
            let mut lru = self.budget.lru.lock();
            let best = lru.live.get(&self.id)?.iter()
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
            (best.0, lru.value(best.1)?.decoded()?)
        };
        Some((generation, typed(value)?))
    }

    /// Single-flight live side-index state residency keyed by [`LiveSlot`].
    pub async fn get_or_load_live<T, E, F, Fut>(&self, slot: LiveSlot, loader: F) -> std::result::Result<Arc<T>, E>
    where
        T: Cached,
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = std::result::Result<Arc<T>, E>>,
    {
        if let Some(hit) = self.live::<T>(&slot) {
            return Ok(hit);
        }
        if !self.shares_reads {
            return loader().await;
        }
        let flight_key = FlightKey::Live(Family::of::<T>(), slot.clone());
        let lock = self.flight_lock(&flight_key);
        let outcome = {
            let _guard = lock.lock().await;
            if let Some(hit) = self.live::<T>(&slot) {
                Ok(hit)
            } else {
                let loaded = loader().await?;
                let _ = self.insert_live(slot, Arc::clone(&loaded));
                Ok(loaded)
            }
        };
        self.release_flight_lock(&flight_key, &lock);
        outcome
    }

    /// Drops all resident live side-index state for `(database, table)`.
    pub fn invalidate_live(&self, database: &str, table: &str) {
        let removed = self.budget.lru.lock().remove_live(self.id, database, table);
        drop(removed);
    }
}

impl Drop for BufferPool {
    fn drop(&mut self) {
        let removed = self.budget.lru.lock().remove_pool(self.id);
        drop(removed);
    }
}

#[cfg(test)]
mod fairness_tests {
    use rtdb_store::ObjectStore as _;
    use super::*;
    use rtdb_store::memory::MemoryStore;
    use bytes::Bytes;

    #[tokio::test]
    async fn a_scan_samples_its_budget_clock_for_the_merge_gap() {
        use std::time::Duration;

        struct ScanClock {
            origin: rtdb_effects::Tick,
            samples: AtomicU64,
        }

        impl Monotonic for ScanClock {
            fn now(&self) -> rtdb_effects::Tick {
                self.origin.saturating_add(Duration::from_millis(8 * self.samples.fetch_add(1, Ordering::Relaxed)))
            }
            fn sleep_until(&self, _: rtdb_effects::Tick) -> rtdb_effects::Pause<'_> { Box::pin(std::future::ready(())) }
            fn yield_now(&self) -> rtdb_effects::Pause<'_> { Box::pin(tokio::task::yield_now()) }
            fn cooperate(&self) -> rtdb_effects::Pause<'_> { Box::pin(tokio::task::consume_budget()) }
        }

        let clock: Arc<dyn Monotonic> = Arc::new(ScanClock { origin: rtdb_effects::system::monotonic().now(), samples: AtomicU64::new(0) });
        let budget = CacheBudget::with_clock(MemoryBudget::new(100), clock);
        let store = Arc::new(MemoryStore::default());
        let key = ObjectKey::new("scan").unwrap();
        store.put(&key, Bytes::from_static(b"scan")).await.unwrap();
        let pool = BufferPool::with_budget(store, budget);
        assert_eq!(pool.scan_merge_gap(), 65_536);
        pool.get_scan_range(&key, 0..4).await.unwrap();
        assert_eq!(pool.scan_merge_gap(), 73_728);
    }

    #[tokio::test]
    async fn one_pools_idle_entries_cannot_starve_another_pool_sharing_its_budget() {
        let budget = CacheBudget::new(100, rtdb_effects::system::monotonic());
        let (first_store, second_store) = (Arc::new(MemoryStore::default()), Arc::new(MemoryStore::default()));
        for index in 0..4 { first_store.put(&ObjectKey::new(format!("a{index}")).unwrap(), Bytes::from(vec![1u8; 25])).await.unwrap(); }
        second_store.put(&ObjectKey::new("b").unwrap(), Bytes::from(vec![2u8; 60])).await.unwrap();
        let first = BufferPool::with_budget(first_store, Arc::clone(&budget));
        let second = BufferPool::with_budget(second_store, Arc::clone(&budget));
        for index in 0..4 { drop(first.get(&ObjectKey::new(format!("a{index}")).unwrap()).await.unwrap()); }
        assert_eq!(budget.retained_bytes(), 100, "the first pool's idle entries fill the budget");
        let lease = second.get(&ObjectKey::new("b").unwrap()).await.expect("the second pool evicts the first pool's idle entries");
        assert_eq!(lease.as_slice().len(), 60);
        assert_eq!(budget.retained_bytes(), 85, "only as many as it needed");
    }

    #[tokio::test]
    async fn a_request_larger_than_the_budget_evicts_nothing() {
        let budget = CacheBudget::new(100, rtdb_effects::system::monotonic());
        let (small, large) = (Arc::new(MemoryStore::default()), Arc::new(MemoryStore::default()));
        small.put(&ObjectKey::new("a").unwrap(), Bytes::from(vec![1u8; 50])).await.unwrap();
        large.put(&ObjectKey::new("b").unwrap(), Bytes::from(vec![2u8; 200])).await.unwrap();
        let first = BufferPool::with_budget(small, Arc::clone(&budget));
        let second = BufferPool::with_budget(large, Arc::clone(&budget));
        drop(first.get(&ObjectKey::new("a").unwrap()).await.unwrap());
        assert!(matches!(second.get(&ObjectKey::new("b").unwrap()).await, Err(Error::MemoryLimit { .. })));
        assert_eq!(budget.retained_bytes(), 50, "the other pool's entry survives");
    }

    #[tokio::test]
    async fn a_prepaid_cache_admits_and_retains_objects_during_ordinary_pressure() {
        let parent = MemoryBudget::new(200);
        let prepaid = CacheBudget::with_clock(parent.prepay(100).unwrap(), rtdb_effects::system::monotonic());
        let store = Arc::new(MemoryStore::default());
        let a = ObjectKey::new("a").unwrap();
        let b = ObjectKey::new("b").unwrap();
        store.put(&a, Bytes::from(vec![1; 60])).await.unwrap();
        store.put(&b, Bytes::from(vec![2; 60])).await.unwrap();
        let ordinary = BufferPool::with_budget(store.clone(), CacheBudget::with_clock(Arc::clone(&parent), rtdb_effects::system::monotonic()));
        let audience = BufferPool::with_budget(store, prepaid);
        let held = ordinary.get(&a).await.unwrap();
        let _pressure = parent.reserve(40).unwrap();
        assert_eq!(parent.used_bytes(), parent.limit_bytes());
        assert!(matches!(ordinary.get(&b).await, Err(Error::MemoryLimit { .. })));
        assert!(!audience.holds(&a));
        drop(audience.get(&a).await.unwrap());
        drop(held);
        drop(ordinary.get(&b).await.unwrap());
        assert!(!ordinary.holds(&a));
        assert!(audience.holds(&a));
    }
}

#[cfg(test)]
mod view_tests {
    use rtdb_store::ObjectStore as _;
    use super::*;
    use rtdb_store::memory::MemoryStore;
    use bytes::Bytes;

    struct Decoded { _reservation: Arc<MemoryReservation>, readers: Arc<()> }
    impl Cached for Decoded { fn in_use(&self) -> bool { Arc::strong_count(&self.readers) > 1 } }

    fn key(name: &str) -> ObjectKey { ObjectKey::new(name).unwrap() }

    async fn pool_of(budget: &Arc<CacheBudget>, objects: &[(&str, usize)]) -> BufferPool {
        let store = Arc::new(MemoryStore::default());
        for (name, size) in objects { store.put(&key(name), Bytes::from(vec![7u8; *size])).await.unwrap(); }
        BufferPool::with_budget(store, Arc::clone(budget))
    }

    const VIEW_FILE: ViewKey = ViewKey::new(1, 0);
    fn view_page(page: usize) -> ViewKey { ViewKey::new(2, page as u64) }

    fn cache_view(pool: &BufferPool, name: &str, view: ViewKey, bytes: usize) -> bool {
        let Some(reservation) = pool.admit(bytes) else { return false };
        pool.insert_view(&key(name), view, Arc::new(Decoded { _reservation: reservation, readers: Arc::new(()) }))
    }

    #[tokio::test]
    async fn views_and_objects_are_evicted_least_recently_used_first_from_one_budget() {
        let budget = CacheBudget::new(40_000, rtdb_effects::system::monotonic());
        let pool = pool_of(&budget, &[("a", 13_000), ("b", 13_000), ("c", 13_000), ("d", 13_000)]).await;
        for name in ["a", "b", "c"] { drop(pool.get(&key(name)).await.unwrap()); }
        assert!(cache_view(&pool, "a", view_page(0), 4_000), "admitting a view evicts the least recently used object");
        assert!(!pool.holds(&key("a")));
        assert!(pool.holds(&key("b")) && pool.holds(&key("c")));
        for name in ["b", "c"] { drop(pool.get(&key(name)).await.unwrap()); }
        drop(pool.get(&key("d")).await.unwrap());
        assert!(pool.view::<Decoded>(&key("a"), view_page(0)).is_none(), "fetching an object evicts the least recently used view");
        assert!(pool.holds(&key("b")) && pool.holds(&key("c")) && pool.holds(&key("d")));
        assert!(budget.retained_bytes() <= budget.limit_bytes());
    }

    #[tokio::test]
    async fn a_view_in_use_is_kept_and_a_view_that_cannot_fit_is_not_cached() {
        let budget = CacheBudget::new(40_000, rtdb_effects::system::monotonic());
        let pool = pool_of(&budget, &[("a", 32_000)]).await;
        assert!(cache_view(&pool, "f", VIEW_FILE, 4_000));
        let held = pool.view::<Decoded>(&key("f"), VIEW_FILE).unwrap();
        let reader = Arc::clone(&held.readers);
        drop(held);
        let lease = pool.get(&key("a")).await.unwrap();
        assert!(pool.view::<Decoded>(&key("f"), VIEW_FILE).is_some(), "a view whose contents a reader holds is not evicted");
        assert!(!cache_view(&pool, "f", view_page(1), 5_000), "nothing idle is left to evict");
        assert!(!cache_view(&pool, "f", view_page(2), 5_001), "a view larger than an eighth of the budget is never cached");
        assert!(budget.retained_bytes() <= budget.limit_bytes());
        drop((reader, lease));
        assert!(cache_view(&pool, "f", view_page(1), 5_000), "once released, the idle entries make room");
        assert!(pool.view::<Decoded>(&key("f"), view_page(1)).is_some() && pool.view::<Decoded>(&key("f"), VIEW_FILE).is_some());
        assert!(!pool.holds(&key("a")), "the object went first, as the least recently used");
    }

    #[tokio::test]
    async fn the_budget_is_never_exceeded_across_objects_ranges_and_views() {
        let budget = CacheBudget::new(50_000, rtdb_effects::system::monotonic());
        let objects: Vec<(String, usize)> = (0..12).map(|index| (format!("o{index}"), 3_000 + 1_000 * index)).collect();
        let named: Vec<(&str, usize)> = objects.iter().map(|(name, size)| (name.as_str(), *size)).collect();
        let pool = pool_of(&budget, &named).await;
        let mut held = Vec::new();
        for round in 0..200usize {
            let (name, size) = &objects[round * 7 % objects.len()];
            match round % 4 {
                0 => { let lease = pool.get(&key(name)).await.unwrap(); if round % 3 == 0 { held.push(lease); } }
                1 => drop(pool.get_range(&key(name), 0..(*size as u64 / 2)).await.unwrap()),
                2 => { cache_view(&pool, name, view_page(round % 5), 500 + round * 13 % 5_000); }
                _ => if !held.is_empty() { held.remove(0); },
            }
            assert!(budget.retained_bytes() <= budget.limit_bytes());
        }
        drop(held);
        drop(pool);
        assert_eq!(budget.retained_bytes(), 0, "dropping the pool releases every entry it held");
    }

    #[tokio::test]
    async fn one_pools_fetch_evicts_another_pools_idle_views() {
        let budget = CacheBudget::new(40_000, rtdb_effects::system::monotonic());
        let first = pool_of(&budget, &[]).await;
        let second = pool_of(&budget, &[("big", 36_000)]).await;
        for page in 0..4 { assert!(cache_view(&first, "f", view_page(page), 4_000)); }
        assert!(first.pool_retained_bytes() > 16_000);
        assert_eq!(second.pool_retained_bytes(), 0);
        let lease = second.get(&key("big")).await.unwrap();
        let kept = (0..4).filter(|page| first.view::<Decoded>(&key("f"), view_page(*page)).is_some()).count();
        assert!(kept < 4, "the other pool's fetch evicted some views");
        assert!(first.view::<Decoded>(&key("f"), view_page(0)).is_none(), "the oldest first");
        assert!(second.view::<Decoded>(&key("f"), view_page(3)).is_none(), "views belong to the pool that cached them");
        assert_eq!(second.pool_retained_bytes(), 36_000);
        assert_eq!(budget.retained_bytes(), first.pool_retained_bytes() + second.pool_retained_bytes());
        assert!(budget.retained_bytes() <= budget.limit_bytes());
        second.invalidate(&key("big")).await.unwrap();
        assert_eq!(second.pool_retained_bytes(), 36_000);
        drop(lease);
        assert_eq!(second.pool_retained_bytes(), 0);
    }

    #[tokio::test]
    async fn decoded_pages_and_live_slots_share_residency_budget_single_flight_and_predecessor_lookup() {
        use std::sync::atomic::AtomicUsize;

        let budget = CacheBudget::new(40_000, rtdb_effects::system::monotonic());
        let pool = Arc::new(pool_of(&budget, &[("a", 28_000)]).await);
        let page_key = DecodedPageKey { kind: 7, object: key("a"), offset: 64, length: 512 };
        let loads = Arc::new(AtomicUsize::new(0));
        let (p1, p2) = (Arc::clone(&pool), Arc::clone(&pool));
        let (p1_in, p2_in) = (Arc::clone(&p1), Arc::clone(&p2));
        let (k1, k2) = (page_key.clone(), page_key.clone());
        let (l1, l2) = (Arc::clone(&loads), Arc::clone(&loads));
        let (r1, r2) = tokio::join!(
            p1.get_or_load_page::<Decoded, (), _, _>(k1, move || {
                let pool = Arc::clone(&p1_in);
                let loads = l1;
                async move {
                    loads.fetch_add(1, Ordering::SeqCst);
                    let reservation = pool.admit(4_000).unwrap();
                    Ok(Arc::new(Decoded { _reservation: reservation, readers: Arc::new(()) }))
                }
            }),
            p2.get_or_load_page::<Decoded, (), _, _>(k2, move || {
                let pool = Arc::clone(&p2_in);
                let loads = l2;
                async move {
                    loads.fetch_add(1, Ordering::SeqCst);
                    let reservation = pool.admit(4_000).unwrap();
                    Ok(Arc::new(Decoded { _reservation: reservation, readers: Arc::new(()) }))
                }
            }),
        );
        assert!(Arc::ptr_eq(&r1.unwrap(), &r2.unwrap()));
        assert_eq!(loads.load(Ordering::SeqCst), 1, "concurrent page loads deduplicate single-flight");

        let slot1 = LiveSlot { database: "xtdb".into(), table: "public.docs".into(), live_generation: 3, kind: "search".into(), declaration_generation: 1 };
        let slot2 = LiveSlot { live_generation: 8, ..slot1.clone() };
        assert!(pool.insert_live(slot1.clone(), Arc::new(Decoded { _reservation: pool.admit(2_000).unwrap(), readers: Arc::new(()) })));
        assert!(pool.insert_live(slot2.clone(), Arc::new(Decoded { _reservation: pool.admit(2_000).unwrap(), readers: Arc::new(()) })));
        let (pred_gen, _) = pool.nearest_live_predecessor::<Decoded>("xtdb", "public.docs", "search", 1, 10).unwrap();
        assert_eq!(pred_gen, 8);
        let (pred_gen, _) = pool.nearest_live_predecessor::<Decoded>("xtdb", "public.docs", "search", 1, 8).unwrap();
        assert_eq!(pred_gen, 3);
        assert!(pool.nearest_live_predecessor::<Decoded>("xtdb", "public.docs", "search", 1, 3).is_none());

        drop(pool.get(&key("a")).await.unwrap());
        assert!(budget.retained_bytes() <= budget.limit_bytes());
        pool.invalidate_live("xtdb", "public.docs");
        assert!(pool.live::<Decoded>(&slot1).is_none() && pool.live::<Decoded>(&slot2).is_none());
    }

    /// A second residency key family, decoded from the same positions as `Decoded`.
    struct Other { _reservation: Arc<MemoryReservation>, tag: u8 }
    impl Cached for Other {}

    #[tokio::test]
    async fn each_family_holds_its_own_entry_at_one_view_and_one_page() {
        let budget = CacheBudget::new(40_000, rtdb_effects::system::monotonic());
        let pool = pool_of(&budget, &[]).await;
        assert!(cache_view(&pool, "f", VIEW_FILE, 1_000));
        assert!(pool.view::<Other>(&key("f"), VIEW_FILE).is_none(), "a view of one family is not found under another");
        let other = Arc::new(Other { _reservation: pool.admit(1_000).unwrap(), tag: 7 });
        assert!(pool.insert_view(&key("f"), VIEW_FILE, Arc::clone(&other)));
        assert_eq!(pool.view::<Other>(&key("f"), VIEW_FILE).unwrap().tag, 7);
        assert!(pool.view::<Decoded>(&key("f"), VIEW_FILE).is_some(), "inserting another family replaces nothing");
        drop(other);

        let page = DecodedPageKey { kind: 3, object: key("f"), offset: 0, length: 64 };
        assert!(pool.insert_page(&page, Arc::new(Other { _reservation: pool.admit(500).unwrap(), tag: 9 })));
        assert!(pool.page::<Decoded>(&page).is_none(), "a page of one family is not found under another");
        assert_eq!(pool.page::<Other>(&page).unwrap().tag, 9);
        let loaded = pool.get_or_load_page::<Decoded, (), _, _>(page.clone(), || async {
            Ok(Arc::new(Decoded { _reservation: pool.admit(500).unwrap(), readers: Arc::new(()) }))
        }).await.unwrap();
        assert!(Arc::ptr_eq(&loaded, &pool.page::<Decoded>(&page).unwrap()), "the other family's page does not satisfy this load");
        assert_eq!(pool.page::<Other>(&page).unwrap().tag, 9);
        drop(loaded);

        pool.invalidate(&key("f")).await.unwrap();
        assert!(pool.view::<Decoded>(&key("f"), VIEW_FILE).is_none() && pool.view::<Other>(&key("f"), VIEW_FILE).is_none());
        assert!(pool.page::<Decoded>(&page).is_none() && pool.page::<Other>(&page).is_none(), "invalidating an object drops every family of it");
        drop(pool);
        assert_eq!(budget.retained_bytes(), 0);
    }

    #[tokio::test]
    async fn live_state_lookups_and_predecessors_stay_within_their_family() {
        let budget = CacheBudget::new(40_000, rtdb_effects::system::monotonic());
        let pool = pool_of(&budget, &[]).await;
        let slot = |generation| LiveSlot { database: "xtdb".into(), table: "public.docs".into(), live_generation: generation, kind: "search".into(), declaration_generation: 1 };
        assert!(pool.insert_live(slot(3), Arc::new(Decoded { _reservation: pool.admit(1_000).unwrap(), readers: Arc::new(()) })));
        assert!(pool.insert_live(slot(5), Arc::new(Other { _reservation: pool.admit(1_000).unwrap(), tag: 5 })));
        assert!(pool.live::<Other>(&slot(3)).is_none() && pool.live::<Decoded>(&slot(5)).is_none());
        let (generation, _) = pool.nearest_live_predecessor::<Decoded>("xtdb", "public.docs", "search", 1, 10).unwrap();
        assert_eq!(generation, 3, "another family's newer state is not this family's predecessor");
        let (generation, other) = pool.nearest_live_predecessor::<Other>("xtdb", "public.docs", "search", 1, 10).unwrap();
        assert_eq!((generation, other.tag), (5, 5));
        drop(other);
        assert!(pool.insert_live(slot(3), Arc::new(Other { _reservation: pool.admit(1_000).unwrap(), tag: 3 })));
        assert!(pool.live::<Decoded>(&slot(3)).is_some() && pool.live::<Other>(&slot(3)).is_some_and(|other| other.tag == 3));
        pool.invalidate_live("xtdb", "public.docs");
        assert!(pool.live::<Decoded>(&slot(3)).is_none() && pool.live::<Other>(&slot(3)).is_none() && pool.live::<Other>(&slot(5)).is_none());
        drop(pool);
        assert_eq!(budget.retained_bytes(), 0);
    }
}
