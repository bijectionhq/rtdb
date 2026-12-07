use std::{collections::BTreeMap, sync::{Arc, Weak}};
use parking_lot::Mutex;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_effects::{Monotonic, Tick};
use rtdb_metrics::{MetricRegistration, Registry, step::ObservedCounter};
use rtdb_value::error::Result;
use rtdb_read_tiers::disk_cache::{DiskCache, DiskCacheStats, DiskCacheTraffic};
use rtdb_unit_store::cache::CacheBudget;

/// Upstream's `RemoteBufferPool` counters and the bytes the disk cache fetched without keeping, in the order `traffic_totals` lists them.
const TRAFFIC: [&str; 4] = ["disk-cache-misses", "buffer-pool.network.read", "buffer-pool.network.write", "disk-cache-unkept-bytes"];
fn traffic_totals(traffic: DiskCacheTraffic) -> [u64; 4] { [traffic.misses, traffic.network_read_bytes, traffic.network_write_bytes, traffic.unkept_bytes] }

/// Upstream's `LocalStorage` / `RemoteBufferPool` memory-cache counters, in the order `memory_totals` lists them.
const MEMORY_COUNTERS: [&str; 2] = ["memory-cache-misses", "record-batch-requests"];
fn memory_totals(cache: &CacheBudget) -> [u64; 2] { [cache.misses(), cache.record_batch_requests()] }

struct DiskCacheMetrics { cache: Weak<DiskCache>, memory: Arc<MemoryBudget>, monotonic: Arc<dyn Monotonic>, origin: Tick, traffic: Mutex<[ObservedCounter; 4]>, _reservation: Arc<MemoryReservation> }
/// Upstream's `memory-cache-misses` and `record-batch-requests`, counted across every pool sharing the node's cache budget.
struct MemoryCacheMetrics { cache: Weak<CacheBudget>, memory: Arc<MemoryBudget>, monotonic: Arc<dyn Monotonic>, origin: Tick, counters: Mutex<[ObservedCounter; 2]>, _reservation: Arc<MemoryReservation> }
/// The registration observes the cache without extending its lifetime.
/// Retain the returned guard for as long as the cache's gauges should be published.
pub fn register_disk_cache(registry: &Registry, cache: Arc<DiskCache>) -> Result<MetricRegistration> {
    let reservation = registry.memory().reserve(512)?;
    let now = registry.now_ms();
    registry.register_provider(Arc::new(DiskCacheMetrics { cache: Arc::downgrade(&cache), memory: Arc::clone(registry.memory()), monotonic: Arc::clone(registry.monotonic()), origin: registry.origin(), traffic: Mutex::new([ObservedCounter::new(now); 4]), _reservation: reservation }))
}
/// Publishes `memory-cache-misses` and `record-batch-requests` for the pools drawing on `cache`, without extending its lifetime.
pub fn register_memory_cache(registry: &Registry, cache: &Arc<CacheBudget>) -> Result<MetricRegistration> {
    let reservation = registry.memory().reserve(512)?;
    let now = registry.now_ms();
    registry.register_provider(Arc::new(MemoryCacheMetrics { cache: Arc::downgrade(cache), memory: Arc::clone(registry.memory()), monotonic: Arc::clone(registry.monotonic()), origin: registry.origin(), counters: Mutex::new([ObservedCounter::new(now); 2]), _reservation: reservation }))
}
impl DiskCacheMetrics {
    fn rows(&self, step: bool) -> Result<CatalogRows<CatalogMetric>> {
        let reservation = self.memory.reserve(4096)?;
        let Some(cache) = self.cache.upgrade() else { return Ok(CatalogRows::new(Vec::new(), reservation)); };
        let mut rows = gauges(cache.stats());
        let now = self.monotonic.now().saturating_duration_since(self.origin).as_millis().min(i64::MAX as u128) as i64;
        let mut traffic = self.traffic.lock();
        for ((name, counter), total) in TRAFFIC.into_iter().zip(traffic.iter_mut()).zip(traffic_totals(cache.traffic())) {
            counter.observe(total);
            rows.push(CatalogMetric::Counter { name: name.into(), tags: BTreeMap::new(), count: counter.value(now, step) });
        }
        Ok(CatalogRows::new(rows, reservation))
    }
}
#[async_trait::async_trait]
impl CatalogMetrics for DiskCacheMetrics {
    fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> { self.rows(false) }
    fn roll_step(&self, now_ms: i64, closing: bool) {
        let totals = self.cache.upgrade().map(|cache| traffic_totals(cache.traffic()));
        for (index, counter) in self.traffic.lock().iter_mut().enumerate() {
            if let Some(totals) = totals { counter.observe(totals[index]); }
            counter.poll(now_ms, closing);
        }
    }
    async fn sample_step(&self) -> Result<CatalogRows<CatalogMetric>> { self.rows(true) }
}
impl MemoryCacheMetrics {
    fn rows(&self, step: bool) -> Result<CatalogRows<CatalogMetric>> {
        let reservation = self.memory.reserve(2048)?;
        let Some(cache) = self.cache.upgrade() else { return Ok(CatalogRows::new(Vec::new(), reservation)); };
        let now = self.monotonic.now().saturating_duration_since(self.origin).as_millis().min(i64::MAX as u128) as i64;
        let mut counters = self.counters.lock();
        let mut rows = Vec::with_capacity(MEMORY_COUNTERS.len());
        for ((name, counter), total) in MEMORY_COUNTERS.into_iter().zip(counters.iter_mut()).zip(memory_totals(&cache)) {
            counter.observe(total);
            rows.push(CatalogMetric::Counter { name: name.into(), tags: BTreeMap::new(), count: counter.value(now, step) });
        }
        Ok(CatalogRows::new(rows, reservation))
    }
}
#[async_trait::async_trait]
impl CatalogMetrics for MemoryCacheMetrics {
    fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> { self.rows(false) }
    fn roll_step(&self, now_ms: i64, closing: bool) {
        let totals = self.cache.upgrade().map(|cache| memory_totals(&cache));
        for (index, counter) in self.counters.lock().iter_mut().enumerate() {
            if let Some(totals) = totals { counter.observe(totals[index]); }
            counter.poll(now_ms, closing);
        }
    }
    async fn sample_step(&self) -> Result<CatalogRows<CatalogMetric>> { self.rows(true) }
}
fn gauges(stats: DiskCacheStats) -> Vec<CatalogMetric> {
    let free = i128::from(stats.maximum_bytes) - i128::from(stats.used_bytes);
    [("disk-cache.usedBytes", stats.used_bytes as f64), ("disk-cache.freeBytes", free as f64), ("disk-cache.maxSizeBytes", stats.maximum_bytes as f64)]
        .into_iter().map(|(name, value)| CatalogMetric::Gauge { name: name.into(), tags: BTreeMap::new(), unit: Some(rtdb_observe::CatalogMetricUnit::Bytes), value }).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn disk_cache_free_space_is_what_capacity_leaves_beyond_the_kept_regions() {
        let metrics = gauges(DiskCacheStats { maximum_bytes: 10, used_bytes: 7 });
        assert!(metrics.iter().any(|metric| matches!(metric, CatalogMetric::Gauge { name, value, .. } if name == "disk-cache.freeBytes" && *value == 3.0)));
    }
    #[test]
    fn disk_cache_registration_does_not_keep_cache_alive_and_snapshots_retain_values() {
        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(31),
            rtdb_effects::deterministic::FaultPlan::empty(),
        ).unwrap();
        let memory = MemoryBudget::new(1 << 22);
        let registry = Registry::new("node", Arc::clone(&memory), Arc::clone(det.effects().monotonic())).unwrap();
        let directory = tempfile::tempdir().unwrap();
        let cache = DiskCache::open(directory.path(), 128, memory, Arc::clone(crate::host_effects::os_effects().monotonic())).unwrap();
        let registration = register_disk_cache(&registry, Arc::clone(&cache)).unwrap();
        let snapshot = registry.metrics().unwrap();
        drop(cache);
        assert!(!registry.metrics().unwrap().rows().iter().any(|row| row.name().starts_with("disk-cache.")));
        assert_eq!(snapshot.rows().iter().filter(|row| row.name().starts_with("disk-cache.")).count(), 3);
        assert!(snapshot.rows().iter().any(|row| matches!(row, CatalogMetric::Counter { name, count, .. } if name == "disk-cache-misses" && *count == 0.0)));
        assert!(snapshot.rows().iter().any(|row| row.name() == "buffer-pool.network.read"));
        drop(registration);
    }
    #[test]
    fn memory_cache_misses_count_reads_sent_to_the_store_and_step_with_the_registry() {
        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(32),
            rtdb_effects::deterministic::FaultPlan::empty(),
        ).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        det.block_on(async move {
            let memory = MemoryBudget::new(1 << 22);
            let registry = Registry::new("node", Arc::clone(&memory), monotonic).unwrap();
            let budget = CacheBudget::new(1 << 20, &rtdb_testkit::TestHostClock);
            let registration = register_memory_cache(&registry, &budget).unwrap();
            let store = Arc::new(rtdb_testkit::memory_store::MemoryStore::default());
            let key = rtdb_blob::key::ObjectKey::new("object").unwrap();
            rtdb_store::ObjectStore::put(store.as_ref(), &key, bytes::Bytes::from_static(b"bytes")).await.unwrap();
            let pool = rtdb_unit_store::cache::BufferPool::with_budget(store, Arc::clone(&budget));
            drop(pool.get(&key).await.unwrap());
            drop(pool.get(&key).await.unwrap());
            let counter = |rows: &CatalogRows<CatalogMetric>, expected: &str| rows.rows().iter().find_map(|row| match row { CatalogMetric::Counter { name, count, .. } if name == expected => Some(*count), _ => None });
            assert_eq!(counter(&registry.metrics().unwrap(), "memory-cache-misses"), Some(1.0));
            assert_eq!(counter(&registry.metrics().unwrap(), "record-batch-requests"), Some(0.0));
            pool.record_batch_requested();
            pool.record_batch_requested();
            assert_eq!(counter(&registry.metrics().unwrap(), "record-batch-requests"), Some(2.0));
            registry.roll_step(registry.now_ms(), true);
            let step = registry.sample_step().await.unwrap();
            assert_eq!(counter(&step, "memory-cache-misses"), Some(1.0), "a provider with a counter steps rather than failing the exporter");
            assert_eq!(counter(&step, "record-batch-requests"), Some(2.0));
            drop(registration);
        });
    }
}
