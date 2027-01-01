use crate::unit_store::UnitStore;
use rtdb_keys::keyrings::RangeLease;
use rtdb_unit_contract::{error::Error, key::ObjectKey, error::Result};
use rtdb_blob::read_reservation::{ReadReservation, RetainedBytes, reserve_read};
use crate::object_store::{ScanRange, ScanRead};
use futures::{FutureExt, StreamExt, stream::BoxStream};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use bijection_effects::Monotonic;
use std::ops::Range;
use std::sync::{Arc, atomic::{AtomicU64, Ordering}};

use rtdb_blob::ScopedKey;
use rtdb_read_tiers::cache_step::{Found, serves};

use crate::{cache_budget::CacheBudget, decoded_cache::PoolId, decoded_page::Decoded};
pub use crate::decoded_page::DecodedLease;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cache_step;

#[derive(Clone)]
pub struct CacheLease {
    allocation: Arc<RetainedBytes>,
    decoded: Option<DecodedLease>,
    range: Range<usize>,
}

impl AsRef<[u8]> for CacheLease {
    fn as_ref(&self) -> &[u8] { self.as_slice() }
}

impl DecodedLease {
    fn opened(
        lease: RangeLease, budget: &Arc<CacheBudget>, generation: u64, pool: PoolId, unit: &ObjectKey,
    ) -> Self {
        let weak = Arc::downgrade(budget);
        let key = unit.clone();
        Self {
            lease, generation, pool, unit: unit.clone(),
            budget: weak.clone() as std::sync::Weak<dyn std::any::Any + Send + Sync>,
            evict: Arc::new(move || {
                if let Some(budget) = weak.upgrade() {
                    budget.invalidate_decoded_unit(&key);
                }
            }),
        }
    }

    pub fn admits(&self, pool: &BufferPool, key: &ObjectKey) -> bool {
        let budget = Arc::downgrade(&pool.budget);
        let expected: std::sync::Weak<dyn std::any::Any + Send + Sync> = budget;
        let here = cache_step::decoded_lease_here(
            self.pool == pool.id,
            self.unit == *key,
            self.budget.ptr_eq(&expected),
        );
        serves(Found {
            live: self.lease.live(),
            here,
            // A caller asks for no digest here, and `publish` compares the count of erases.
            asked: true, unrevoked: true,
        })
    }

    pub fn publish(&self, pool: &BufferPool, key: &ObjectKey, insert: impl FnOnce()) {
        let admitted = self.admits(pool, key);
        let armed = admitted && self.lease.on_expiry(&self.evict);
        if cache_step::decoded_lease_should_publish(admitted, armed) {
            pool.budget.publish_if_current(self.generation, || self.lease.live(), insert);
        }
    }
}

impl CacheLease {
    pub fn decoded_lease(&self) -> Option<&DecodedLease> { self.decoded.as_ref() }

    /// A lease of the whole allocation.
    pub fn new(allocation: Arc<RetainedBytes>) -> Self {
        let range = 0..allocation.len();
        Self { allocation, range, decoded: None }
    }

    #[allow(clippy::indexing_slicing, reason = "A lease begins as its whole allocation, and `slice` checks each narrower range.")]
    pub fn as_slice(&self) -> &[u8] { &self.allocation.as_slice()[self.range.clone()] }
    pub fn is_partial_allocation(&self) -> bool { cache_step::is_partial_slice(self.range.len(), self.allocation.len()) }

    /// The slice retains the entire allocation and its byte reservation.
    pub fn slice(&self, range: Range<usize>) -> Result<Self> {
        let Some((start, end)) = cache_step::subslice_bounds(self.range.start, self.range.len(), range.start, range.end) else {
            return Err(Error::InvalidRange {
                key: "cache lease".into(), start: range.start as u64,
                end: range.end as u64, length: self.range.len() as u64,
            });
        };
        Ok(Self { allocation: self.allocation.clone(), decoded: self.decoded.clone(), range: start..end })
    }
}

fn range_length(key: &ObjectKey, range: &Range<u64>, length: u64) -> Result<usize> {
    cache_step::checked_range_length(range.start, range.end, length)
        .ok_or_else(|| Error::InvalidRange { key: key.to_string(), start: range.start, end: range.end, length })
}

/// Room in the budget of the caller. Its refusal says whether waiting helps, so it reaches the caller as it is.
fn reserve_from(memory: &Arc<MemoryBudget>, bytes: usize) -> Result<Arc<MemoryReservation>> {
    memory.reserve(bytes).map_err(Error::Anomaly)
}

/// Events observed through one pool view. No subtraction of shared cache totals.
#[derive(Default, Debug)]
pub struct ReadIo {
    transfers: AtomicU64,
    transferred_bytes: AtomicU64,
    decoded_hits: AtomicU64,
    page_decodes: AtomicU64,
    lookahead_queued: AtomicU64,
    routed_files: AtomicU64,
    visited_pages: AtomicU64,
    decoded_page_bytes: AtomicU64,
    live_route_bytes: AtomicU64,
    identity_rows: AtomicU64,
    history_rows: AtomicU64,
    identity_event_bytes: AtomicU64,
    history_event_bytes: AtomicU64,
    discarded_history_bytes: AtomicU64,
    materialized_event_bytes: AtomicU64,
    unmeasured_events: AtomicU64,
}

impl ReadIo {
    pub fn transfers(&self) -> u64 { self.transfers.load(Ordering::Relaxed) }
    pub fn transferred_bytes(&self) -> u64 { self.transferred_bytes.load(Ordering::Relaxed) }
    pub fn decoded_hits(&self) -> u64 { self.decoded_hits.load(Ordering::Relaxed) }
    pub fn identity_rows(&self) -> u64 { self.identity_rows.load(Ordering::Relaxed) }
    pub fn history_rows(&self) -> u64 { self.history_rows.load(Ordering::Relaxed) }
    pub fn history_event_bytes(&self) -> u64 { self.history_event_bytes.load(Ordering::Relaxed) }
    pub fn discarded_history_bytes(&self) -> u64 { self.discarded_history_bytes.load(Ordering::Relaxed) }
    pub fn routed_files(&self) -> u64 { self.routed_files.load(Ordering::Relaxed) }
    pub fn visited_pages(&self) -> u64 { self.visited_pages.load(Ordering::Relaxed) }
    pub fn page_decodes(&self) -> u64 { self.page_decodes.load(Ordering::Relaxed) }

    fn transferred(&self, bytes: usize) {
        self.transfers.fetch_add(1, Ordering::Relaxed);
        self.transferred_bytes.fetch_add(bytes as u64, Ordering::Relaxed);
    }
}

pub struct BufferPool {
    io: Option<Arc<ReadIo>>,
    store: Arc<UnitStore>,
    budget: Arc<CacheBudget>,
    memory: Arc<MemoryBudget>,
    id: PoolId,
    scan_timing: Arc<ScanTiming>,
    read_ctx: rtdb_blob::ReadContextSource,
}

struct ScanTiming { latency_micros: AtomicU64, bytes_per_millisecond: AtomicU64 }

impl Default for ScanTiming {
    fn default() -> Self {
        Self { latency_micros: AtomicU64::new(4000), bytes_per_millisecond: AtomicU64::new(32 * 1024) }
    }
}

impl ScanTiming {
    fn observe(&self, len: usize, elapsed: std::time::Duration) {
        let micros = cache_step::scan_micros_floor(cache_step::elapsed_micros(elapsed.as_micros()));
        let (estimate, sample) = if cache_step::is_small_scan_sample(len) {
            (&self.latency_micros, cache_step::clamp_latency_sample(micros))
        } else {
            let latency = self.latency_micros.load(Ordering::Relaxed);
            (&self.bytes_per_millisecond, cache_step::scan_rate_sample(len as u64, micros, latency))
        };
        let mut old = estimate.load(Ordering::Relaxed);
        loop {
            let next = cache_step::ewma_step(old, sample);
            match estimate.compare_exchange_weak(old, next, Ordering::Relaxed, Ordering::Relaxed) {
                Ok(_) => break,
                Err(current) => old = current,
            }
        }
    }

    fn merge_gap(&self) -> u64 {
        if rtdb_buggify::buggify!("unit_store.scan.tiny_merge_gap", 150_000) {
            return 1;
        }
        let latency = self.latency_micros.load(Ordering::Relaxed);
        let rate = self.bytes_per_millisecond.load(Ordering::Relaxed);
        cache_step::merge_gap_bytes(latency, rate)
    }
}

impl BufferPool {
    /// Share all admission, cache and context state, isolating only the observation.
    pub fn observe_io(&self) -> (Arc<Self>, Arc<ReadIo>) {
        let io = Arc::new(ReadIo::default());
        let pool = Self {
            io: Some(Arc::clone(&io)),
            store: Arc::clone(&self.store),
            budget: Arc::clone(&self.budget),
            memory: Arc::clone(&self.memory),
            id: self.id,
            scan_timing: Arc::clone(&self.scan_timing),
            read_ctx: self.read_ctx.clone(),
        };
        (Arc::new(pool), io)
    }

    pub fn record_file_route(&self) {
        if let Some(io) = &self.io { io.routed_files.fetch_add(1, Ordering::Relaxed); }
    }

    /// The decoded footprint of a visited page includes hits in the decoded cache.
    pub fn record_page_visit(&self, bytes: impl FnOnce() -> usize) {
        if let Some(io) = &self.io {
            io.visited_pages.fetch_add(1, Ordering::Relaxed);
            io.decoded_page_bytes.fetch_add(bytes() as u64, Ordering::Relaxed);
        }
    }

    /// Logical size of live directory entries and headers examined, including misses.
    pub fn record_live_route(&self, bytes: usize) {
        if let Some(io) = &self.io {
            io.live_route_bytes.fetch_add(bytes as u64, Ordering::Relaxed);
        }
    }

    /// Count a selected source row before even its decode reservation can fail.
    pub fn record_feed_visit(&self, identity: bool) {
        if let Some(io) = &self.io {
            let counter = if identity { &io.identity_rows } else { &io.history_rows };
            counter.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn record_feed_event(&self, identity: bool, bytes: impl FnOnce() -> Option<usize>) {
        if let Some(io) = &self.io {
            let counter = if identity { &io.identity_event_bytes } else { &io.history_event_bytes };
            self.record_materialized_event(|| bytes().inspect(|size| {
                counter.fetch_add(*size as u64, Ordering::Relaxed);
            }));
        }
    }

    pub fn record_discarded_history(&self, bytes: usize) {
        if let Some(io) = &self.io {
            io.discarded_history_bytes.fetch_add(bytes as u64, Ordering::Relaxed);
        }
    }

    pub fn record_materialized_event(&self, bytes: impl FnOnce() -> Option<usize>) {
        if let Some(io) = &self.io {
            match bytes() {
                Some(size) => io.materialized_event_bytes.fetch_add(size as u64, Ordering::Relaxed),
                None => io.unmeasured_events.fetch_add(1, Ordering::Relaxed),
            };
        }
    }

    pub fn record_decoded_hit(&self) {
        if let Some(io) = &self.io { io.decoded_hits.fetch_add(1, Ordering::Relaxed); }
    }

    pub fn record_page_decode(&self) {
        self.budget.record_page_decode();
        if let Some(io) = &self.io { io.page_decodes.fetch_add(1, Ordering::Relaxed); }
    }

    pub fn record_lookahead(&self) {
        if let Some(io) = &self.io { io.lookahead_queued.fetch_add(1, Ordering::Relaxed); }
    }

    pub fn monotonic(&self) -> &Arc<dyn Monotonic> { self.budget.monotonic() }

    pub fn new(store: Arc<UnitStore>, byte_limit: usize, monotonic: Arc<dyn Monotonic>) -> Self {
        Self::with_budget(store, CacheBudget::new(byte_limit, monotonic))
    }

    /// A buffer pool backed by the sealed units of a fresh memory leaf ([`crate::memory::units`]).
    #[cfg(any(test, feature = "test-support"))]
    pub fn in_memory(byte_limit: usize, monotonic: Arc<dyn Monotonic>) -> Self {
        Self::new(Arc::new(crate::memory::units()), byte_limit, monotonic)
    }

    /// Shares an allocation ceiling across pools: every read lease any of them holds is charged to `budget`.
    pub fn with_budget(store: Arc<UnitStore>, budget: Arc<CacheBudget>) -> Self {
        let id = budget.next_pool_id();
        let memory = budget.memory().scope();
        Self {
            store,
            budget,
            memory,
            id,
            io: None,
            scan_timing: Arc::new(ScanTiming::default()),
            read_ctx: rtdb_blob::ReadContextSource::fixed(rtdb_blob::ReadContext::foreground()),
        }
    }

    /// Returns a view of this pool sharing the same cache budget, coalescing locks and timing
    /// state while binding every backing store read to `ctx` (Pass G §3.2).
    pub fn with_read_context(&self, ctx: &rtdb_blob::ReadContext) -> Arc<Self> {
        self.with_read_context_source(rtdb_blob::ReadContextSource::fixed(ctx.clone()))
    }

    /// Returns a view of this pool sharing the same cache state while binding every backing store
    /// read to `source` (Pass G §3.2).
    pub fn with_read_context_source(&self, source: rtdb_blob::ReadContextSource) -> Arc<Self> {
        let read_ctx = self.read_ctx.overlay(&source);
        let store = Arc::new(self.store.with_read_context_source(&source));
        Arc::new(Self {
            store,
            budget: Arc::clone(&self.budget),
            memory: Arc::clone(&self.memory),
            id: self.id,
            io: self.io.clone(),
            scan_timing: Arc::clone(&self.scan_timing),
            read_ctx,
        })
    }

    /// Whether `other` is the same logical buffer pool (including context-bound views of it).
    pub fn same_pool(&self, other: &Self) -> bool {
        cache_step::same_logical_pool(self.id == other.id, Arc::ptr_eq(&self.budget, &other.budget))
    }

    pub fn retained_bytes(&self) -> usize { self.budget.retained_bytes() }
    pub fn budget(&self) -> &Arc<CacheBudget> { &self.budget }
    /// Records a record-batch lookup against this pool's cache budget, upstream's `record-batch-requests`.
    pub fn record_batch_requested(&self) { self.budget.record_batch_requested(); }
    pub fn scan_merge_gap(&self) -> u64 { self.scan_timing.merge_gap() }
    pub fn scan_byte_limit(&self) -> usize { self.memory.limit_bytes() }

    /// The shared admission budget as charged by this pool's serving reads.
    pub fn read_memory(&self) -> &Arc<MemoryBudget> { &self.memory }

    /// Bytes charged to this pool, including decoded views and outstanding read leases.
    pub fn pool_retained_bytes(&self) -> usize { self.memory.used_bytes() }

    pub fn object_store(&self) -> &Arc<UnitStore> { &self.store }

    /// A candidate for a later checked lookup. This can only suppress speculative I/O.
    pub fn may_have_decoded(&self, unit: &ObjectKey, page: usize, projection_fingerprint: u64) -> bool {
        let key = crate::decoded_cache::DecodedCacheKey::new(ScopedKey::new(self.id, unit.clone()), page, projection_fingerprint);
        self.budget.decoded_cache().contains(&key)
    }

    /// A decoded page of `unit` that this pool or a view of it cached, if `accepts` takes it.
    pub fn get_decoded<T: Decoded>(
        &self, unit: &ObjectKey, page: usize, projection_fingerprint: u64, accepts: impl FnOnce(&T) -> bool,
    ) -> Option<Arc<T>> {
        self.budget.get_decoded(ScopedKey::new(self.id, unit.clone()), page, projection_fingerprint, accepts)
    }

    /// As [`Self::get_decoded`], with the reservation that funds the entry ([`CacheBudget::get_decoded_held`]).
    pub fn get_decoded_held<T: Decoded>(
        &self, unit: &ObjectKey, page: usize, projection_fingerprint: u64, accepts: impl FnOnce(&T) -> bool,
    ) -> Option<(Arc<T>, Arc<MemoryReservation>)> {
        self.budget.get_decoded_held(ScopedKey::new(self.id, unit.clone()), page, projection_fingerprint, accepts)
    }

    /// Caches a decoded page of `unit` for this pool and its views.
    pub fn insert_decoded<T: Decoded>(
        &self, unit: ObjectKey, page: usize, projection_fingerprint: u64, value: Arc<T>, size_bytes: usize,
    ) -> bool {
        self.budget.insert_decoded(ScopedKey::new(self.id, unit), page, projection_fingerprint, value, size_bytes)
    }

    /// As [`Self::insert_decoded`], answering with the entry's reservation, or `None` where it was not cached.
    pub fn insert_decoded_held<T: Decoded>(
        &self, unit: ObjectKey, page: usize, projection_fingerprint: u64, value: Arc<T>, size_bytes: usize,
    ) -> Option<Arc<MemoryReservation>> {
        self.budget.insert_decoded_held(ScopedKey::new(self.id, unit), page, projection_fingerprint, value, size_bytes)
    }

    fn reserve(&self, bytes: usize) -> Result<Arc<MemoryReservation>> {
        self.budget.reserve_in(&self.memory, bytes)
    }

    /// Drops decoded pages and the object's disk copy from this pool's store. Outstanding leases keep their bytes.
    pub async fn invalidate(&self, key: &ObjectKey) -> Result<()> {
        self.budget.invalidate_decoded_unit(key);
        self.store.forget(key).await
    }

    async fn fetch(&self, key: &ObjectKey, range: Range<u64>, reserve: impl Fn(usize) -> Result<Arc<MemoryReservation>>) -> Result<CacheLease> {
        let length = range_length(key, &range, range.end)?;
        let allocation = self.store.scan_range_allocation(key, length)?;
        let reservation = reserve_read(length, allocation, reserve)?;
        self.budget.missed();
        let allocation = Arc::new(self.store.get_reserved_range(key, range, reservation).await?);
        if let Some(io) = &self.io { io.transferred(length); }
        Ok(CacheLease::new(allocation))
    }

    /// `range` of an object, fetched and charged to the pool's budget for as long as the lease lives, but not kept.
    pub async fn get_range(&self, key: &ObjectKey, range: Range<u64>) -> Result<CacheLease> {
        self.fetch(key, range, |length| self.reserve(length)).await
    }

    /// The length to look for an object's trailer at. See [`UnitStore::head`] for what a wrong one does.
    pub async fn scan_length(&self, key: &ObjectKey) -> Result<u64> {
        Ok(self.store.head(key).await?.size)
    }

    pub async fn scan_range(&self, key: &ObjectKey, range: Range<u64>, fallback: &Arc<MemoryBudget>) -> Result<CacheLease> {
        self.fetch_scan_range(key, range, |length| self.reserve(length).or_else(|_| reserve_from(fallback, length))).await
    }

    pub async fn scan_range_with_length(
        &self, key: &ObjectKey, object_length: u64, range: Range<u64>, fallback: &Arc<MemoryBudget>,
    ) -> Result<CacheLease> {
        self.scan_known_range(key, object_length, range, fallback).await
    }

    pub async fn scan_known_range(&self, key: &ObjectKey, length: u64, range: Range<u64>, fallback: &Arc<MemoryBudget>) -> Result<CacheLease> {
        if !cache_step::scan_known_range_valid(range.start, range.end, length) {
            return Err(Error::InvalidRange { key: key.to_string(), start: range.start, end: range.end, length });
        }
        let started = self.budget.monotonic().now();
        let lease = self.scan_ranges(key, length, [range], fallback)?.next().await
            .ok_or_else(|| Error::CorruptUnit { key: key.to_string(), reason: "A scan omitted the requested range".into() })??;
        self.scan_timing.observe(lease.as_slice().len(), self.budget.monotonic().now().saturating_duration_since(started));
        Ok(lease)
    }

    fn reserve_scan(&self, key: &ObjectKey, length: u64, range: Range<u64>, fallback: &Arc<MemoryBudget>) -> Result<ScanRange> {
        let bytes = range_length(key, &range, length)?;
        let allocation = self.store.scan_range_allocation(key, bytes)?;
        let reservation = reserve_read(bytes, allocation, |bytes| self.reserve(bytes).or_else(|_| reserve_from(fallback, bytes)))?;
        Ok(ScanRange { range, reservation })
    }

    /// Each of `ranges` of the unit, in order, each charged to the pool's budget or else to `fallback`.
    pub fn scan_ranges(&self, key: &ObjectKey, length: u64, ranges: impl IntoIterator<Item = Range<u64>>,
        fallback: &Arc<MemoryBudget>) -> Result<BoxStream<'static, Result<CacheLease>>> {
        let ranges = ranges.into_iter().map(|range| self.reserve_scan(key, length, range, fallback)).collect::<Result<Vec<_>>>()?;
        let read = ScanRead { key: key.clone(), length, ranges, scratch: Arc::clone(fallback) };
        let budget = Arc::clone(&self.budget);
        let pool = self.id;
        let unit = key.clone();
        let generation = budget.fill_generation();
        let io = self.io.clone();
        Ok(Arc::clone(&self.store).get_reserved_scan_ranges(read).map(move |result| {
            budget.missed();
            result.map(|(bytes, lease)| {
                let len = bytes.len();
                if let Some(io) = &io { io.transferred(len); }
                let decoded = lease.map(|lease| DecodedLease::opened(lease, &budget, generation, pool, &unit));
                CacheLease { allocation: Arc::new(bytes), range: 0..len, decoded }
            })
        }).boxed())
    }

    /// Fetches a range without populating the disk cache with the whole object and charges the shared pool.
    #[cfg(test)]
    pub async fn get_scan_range(&self, key: &ObjectKey, range: Range<u64>) -> Result<CacheLease> {
        self.fetch_scan_range(key, range, |length| self.reserve(length)).await
    }

    async fn fetch_scan_range(&self, key: &ObjectKey, range: Range<u64>,
        reserve: impl Fn(usize) -> Result<Arc<MemoryReservation>>) -> Result<CacheLease> {
        let length = range_length(key, &range, range.end)?;
        let allocation = self.store.scan_range_allocation(key, length)?;
        let reservation = reserve_read(length, allocation, reserve)?;
        self.budget.missed();
        let started = self.budget.monotonic().now();
        let allocation = self.store.get_reserved_scan_range(key, range, reservation).await?;
        if let Some(io) = &self.io { io.transferred(length); }
        self.scan_timing.observe(length, self.budget.monotonic().now().saturating_duration_since(started));
        Ok(CacheLease::new(Arc::new(allocation)))
    }

    /// Admit the decoded length before opening a whole publication by its sealed digest.
    pub async fn get_sealed_exact_or(
        &self, key: &ObjectKey, expected: &rtdb_blob::ExpectedObject, length: usize, fallback: &Arc<MemoryBudget>,
    ) -> Result<CacheLease> {
        let reservation = self.reserve_exact_read(key, length, fallback)?;
        self.budget.missed();
        let ctx = reservation.read_context(&self.read_ctx.current());
        let store = self.store.with_read_context(&ctx);
        let generation = self.budget.fill_generation();
        // Keep the tiered read behind the same boxed I/O boundary as UnitStore::read_object.
        let (bytes, lease) = store.read_sealed(key, expected).boxed().await?;
        let allocation = Arc::new(reservation.finish(bytes)?);
        if let Some(io) = &self.io { io.transferred(length); }
        let decoded = lease.map(|lease| DecodedLease::opened(lease, &self.budget, generation, self.id, key));
        Ok(CacheLease { allocation, range: 0..length, decoded })
    }

    fn reserve_exact_read(&self, key: &ObjectKey, length: usize, fallback: &Arc<MemoryBudget>) -> Result<ReadReservation> {
        let allocation = self.store.exact_object_allocation(key, length)?;
        reserve_read(length, allocation, |bytes| self.reserve(bytes).or_else(|_| reserve_from(fallback, bytes)))
    }

    async fn fetch_whole(&self, key: &ObjectKey, length: usize, reserve: impl Fn(usize) -> Result<Arc<MemoryReservation>>) -> Result<Arc<RetainedBytes>> {
        let allocation = self.store.whole_object_allocation(key, length)?;
        let reservation = reserve_read(length, allocation, reserve)?;
        self.budget.missed();
        let bytes = self.store.get_reserved_object(key, reservation).await?;
        if let Some(io) = &self.io { io.transferred(bytes.len()); }
        Ok(Arc::new(bytes))
    }

    /// As `get`, except that an object the pool cannot admit is read whole under `fallback`, and not kept.
    pub async fn get_or(&self, key: &ObjectKey, fallback: &Arc<MemoryBudget>) -> Result<CacheLease> {
        match self.get(key).await {
            Err(Error::MemoryLimit { .. }) => {
                let size = self.store.head_fresh(key).await?.size;
                let size = usize::try_from(size).map_err(|_| self.budget.limit_error(usize::MAX))?;
                let allocation = self.fetch_whole(key, size, |bytes| reserve_from(fallback, bytes)).await?;
                Ok(CacheLease::new(allocation))
            }
            fetched => fetched,
        }
    }

    /// The whole object, read and charged to the pool's budget for as long as the lease lives, but not kept.
    ///
    /// Its length is the provider's. The bytes end where the length says, and nothing that opens could tell that a copy's
    /// damaged header had named an earlier end.
    pub async fn get(&self, key: &ObjectKey) -> Result<CacheLease> {
        if rtdb_buggify::buggify!("unit_store.pool.yield_before_get", 80_000) {
            rtdb_effects::yield_now().await;
        }
        let size = self.store.head_fresh(key).await?.size;
        let size = usize::try_from(size).map_err(|_| self.budget.limit_error(usize::MAX))?;
        let allocation = self.fetch_whole(key, size, |bytes| self.reserve(bytes)).await?;
        Ok(CacheLease::new(allocation))
    }
}

#[cfg(test)]
mod fairness_tests {
    use super::*;

    #[test]
    fn visits_belong_only_to_the_observed_view() {
        let pool = BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic());
        let (reader, io) = pool.observe_io();
        let (_, other) = pool.observe_io();
        pool.record_page_visit(|| panic!("unobserved"));
        reader.record_file_route();
        reader.record_page_visit(|| 128);
        reader.record_page_visit(|| 256);
        reader.record_materialized_event(|| Some(97));
        assert_eq!((io.routed_files(), io.visited_pages()), (1, 2));
        assert_eq!(io.decoded_page_bytes.load(Ordering::Relaxed), 384);
        assert_eq!(io.materialized_event_bytes.load(Ordering::Relaxed), 97);
        assert_eq!((other.routed_files(), other.visited_pages()), (0, 0));
    }

    #[tokio::test]
    async fn a_scan_samples_its_budget_clock_for_the_merge_gap() {
        use std::time::Duration;

        struct ScanClock {
            origin: bijection_effects::Tick,
            samples: AtomicU64,
        }

        impl Monotonic for ScanClock {
            fn now(&self) -> bijection_effects::Tick {
                self.origin.saturating_add(Duration::from_millis(8 * self.samples.fetch_add(1, Ordering::Relaxed)))
            }
            fn sleep_until(&self, _: bijection_effects::Tick) -> bijection_effects::Pause<'_> { Box::pin(std::future::ready(())) }
            fn yield_now(&self) -> bijection_effects::Pause<'_> { Box::pin(tokio::task::yield_now()) }
            fn cooperate(&self) -> bijection_effects::Pause<'_> { Box::pin(tokio::task::consume_budget()) }
        }

        let clock: Arc<dyn Monotonic> = Arc::new(ScanClock { origin: rtdb_effects::system::monotonic().now(), samples: AtomicU64::new(0) });
        let budget = CacheBudget::with_clock(MemoryBudget::new(100), clock);
        let store = crate::memory::writer();
        let key = pool_tests::unit(&store, "scan", b"scan").await;
        let pool = BufferPool::with_budget(store, budget);
        assert_eq!(pool.scan_merge_gap(), 65_536);
        pool.get_scan_range(&key, 0..4).await.unwrap();
        assert_eq!(pool.scan_merge_gap(), 73_728);
    }
}

#[cfg(test)]
mod pool_tests {
    use super::*;
    use bytes::Bytes;
    use rtdb_unit_contract::unit_name::UnitName;
    use rtdb_storage_encoding::page_layout::FIXED;

    /// `bytes` published as the unit `~objects/pool/<name>` of `store`, and its key.
    pub(super) async fn unit(store: &crate::unit_store::UnitStore, name: &str, bytes: &'static [u8]) -> ObjectKey {
        let key = ObjectKey::new(format!("~objects/pool/{name}")).unwrap();
        store.put_unit(&UnitName::new(key.clone()).unwrap(), &FIXED, Bytes::from_static(bytes)).await.unwrap();
        key
    }

    #[tokio::test]
    async fn cache_failure_does_not_poison_later_fetches() {
        let store = crate::memory::writer();
        let key = ObjectKey::new("~objects/pool/later").unwrap();
        let cache = BufferPool::new(store.clone(), 8, rtdb_effects::system::monotonic());
        assert!(matches!(cache.get(&key).await, Err(Error::MissingObject(_))));
        unit(&store, "later", b"present").await;
        let (first, io) = cache.observe_io();
        let (second, other) = cache.observe_io();
        assert!(first.same_pool(&second));
        assert_eq!(first.get(&key).await.unwrap().as_slice(), b"present");
        assert_eq!(io.transferred_bytes.load(Ordering::Relaxed), 7);
        assert_eq!(other.transfers.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn a_scan_reads_each_range_of_the_unit_in_order() {
        let store = crate::memory::writer();
        let key = unit(&store, "ranges", b"abcdef").await;
        let pool = BufferPool::new(store, 64, rtdb_effects::system::monotonic());
        let memory = MemoryBudget::new(64);
        let leases = pool.scan_ranges(&key, 6, [0..2, 3..6], &memory).unwrap().collect::<Vec<_>>().await;
        let bytes = leases.into_iter().map(|lease| lease.unwrap().as_slice().to_vec()).collect::<Vec<_>>();
        assert_eq!(bytes, [b"ab".to_vec(), b"def".to_vec()]);
        assert!(pool.scan_ranges(&key, 6, [4..7], &memory).is_err(), "a range past the object's length is refused");
    }

    #[tokio::test]
    async fn reserved_reads_reject_a_different_range_length() {
        use rtdb_blob::read_reservation::ReadReservation;
        let store = crate::memory::writer();
        let key = unit(&store, "object", b"abc").await;
        assert!(store.get_reserved_range(&key, 0..3, ReadReservation::new(2, ())).await.is_err());
    }

    #[tokio::test]
    async fn a_pool_keeps_nothing_it_read_and_a_lease_keeps_its_charge() {
        let store = crate::memory::writer();
        let key = unit(&store, "object", b"first").await;
        let budget = CacheBudget::new(5, rtdb_effects::system::monotonic());
        let pool = BufferPool::with_budget(store, budget.clone());
        let lease = pool.get(&key).await.unwrap();
        assert_eq!(budget.retained_bytes(), 5);
        assert!(matches!(pool.get(&key).await, Err(Error::MemoryLimit { limit: 5, .. })), "a second read is not served from the first");
        assert_eq!(lease.as_slice(), b"first");
        drop(lease);
        assert_eq!(budget.retained_bytes(), 0, "the pool keeps nothing once the lease is dropped");
    }

    #[tokio::test]
    async fn a_read_that_its_caller_has_no_room_for_keeps_the_reason_of_the_caller() {
        use rtdb_budget::errors::{MEMORY_BUDGET_EXCEEDED, READ_OVER_MEMORY};
        let store = crate::memory::writer();
        let key = unit(&store, "object", &[7; 1000]).await;
        let pool = BufferPool::with_budget(store, CacheBudget::new(1, rtdb_effects::system::monotonic()));
        let ends = |refused: Error| {
            let refused = rtdb_value::error::Anomaly::from(refused);
            assert!(refused.is_memory_exhausted());
            rtdb_budget::memory::end_of_read(refused, true).code
        };
        let small = MemoryBudget::new(100);
        assert_eq!(ends(pool.scan_known_range(&key, 1000, 0..1000, &small).await.err().unwrap()), READ_OVER_MEMORY);
        assert_eq!(ends(pool.get_or(&key, &small).await.err().unwrap()), READ_OVER_MEMORY);
        let busy = MemoryBudget::new(1 << 20);
        let _held = busy.reserve((1 << 20) - 100).unwrap();
        assert_eq!(ends(pool.scan_known_range(&key, 1000, 0..1000, &busy).await.err().unwrap()), MEMORY_BUDGET_EXCEEDED);
    }

    #[test]
    fn a_decoded_page_serves_the_pool_that_cached_it_and_its_views_and_no_other_pool_of_the_budget() {
        let budget = CacheBudget::new(1 << 20, rtdb_effects::system::monotonic());
        let units = Arc::new(crate::memory::units());
        let [first, second] = [(); 2].map(|()| BufferPool::with_budget(units.clone(), budget.clone()));
        let unit = ObjectKey::new("~objects/a/0").unwrap();
        let read = |pool: &BufferPool| pool.get_decoded::<Vec<u8>>(&unit, 0, 1, |_| true).map(|value| value.to_vec());

        assert!(first.insert_decoded(unit.clone(), 0, 1, Arc::new(vec![7_u8]), 64));
        let before = budget.decoded_cache_stats();
        assert!(first.may_have_decoded(&unit, 0, 1));
        assert!(!first.may_have_decoded(&unit, 0, 2));
        assert!(!second.may_have_decoded(&unit, 0, 1));
        let after = budget.decoded_cache_stats();
        assert_eq!((after.hits, after.misses), (before.hits, before.misses));
        assert_eq!((read(&first), read(&first.observe_io().0), read(&second)), (Some(vec![7]), Some(vec![7]), None));
        assert!(second.insert_decoded(unit.clone(), 0, 1, Arc::new(vec![8_u8]), 64));
        assert_eq!((read(&first), read(&second)), (Some(vec![7]), Some(vec![8])));
        assert_eq!(budget.invalidate_decoded_unit(&unit), 2);
        assert!(!first.may_have_decoded(&unit, 0, 1));
        assert_eq!((read(&first), read(&second)), (None, None));
    }

    #[tokio::test]
    async fn database_pools_share_one_ceiling_while_a_detached_pool_lease_remains_live() {
        let (first_store, second_store) = (crate::memory::writer(), crate::memory::writer());
        let key = unit(&first_store, "object", b"first").await;
        unit(&second_store, "object", b"other").await;
        let budget = CacheBudget::new(5, rtdb_effects::system::monotonic());
        let first = BufferPool::with_budget(first_store, budget.clone());
        let second = BufferPool::with_budget(second_store, budget.clone());
        let retained = first.get(&key).await.unwrap();
        drop(first);
        assert_eq!(budget.retained_bytes(), 5);
        assert!(matches!(second.get(&key).await, Err(Error::MemoryLimit { limit: 5, .. })));
        assert_eq!(retained.as_slice(), b"first");
        drop(retained);
        assert_eq!(budget.retained_bytes(), 0);
        assert_eq!(second.get(&key).await.unwrap().as_slice(), b"other");
    }
}
