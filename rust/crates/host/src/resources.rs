#[path = "resources_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod resources_step;
use resources_step as step;

use std::sync::Arc;
use rtdb_budget::memory::MemoryBudget;
use rtdb_telemetry::metrics::Registry;
use rtdb_value::error::Result;
use rtdb_read_tiers::DiskCache;

use crate::config::NodeConfiguration;

/// Opens the disk cache `config` names, with its metric registration; the caller closes the cache once its readers join.
pub(crate) fn open_disk_cache(
    config: &NodeConfiguration, memory: &Arc<MemoryBudget>, metrics: &Arc<Registry>, monotonic: Arc<dyn bijection_effects::Monotonic>,
) -> Result<(Option<Arc<DiskCache>>, Vec<rtdb_observe::registry::MetricRegistration>)> {
    let Some(settings) = &config.disk_cache else { return Ok((None, Vec::new())) };
    std::fs::create_dir_all(&settings.path).map_err(disk_error)?;
    let capacity = match step::capacity(settings.maximum_bytes) {
        step::Capacity::Fixed(bytes) => bytes,
        step::Capacity::VolumeRatio => (fs2::total_space(&settings.path).map_err(disk_error)? as f64 * settings.maximum_ratio) as u64,
    };
    let cache = DiskCache::open(&settings.path, capacity, Arc::clone(memory), monotonic)?;
    let registration = register_disk_cache(metrics, Arc::clone(&cache))?;
    Ok((Some(cache), vec![registration]))
}

const DISK_CACHE_TRAFFIC: [&str; 4] = [
    "disk-cache-misses",
    "buffer-pool.network.read",
    "buffer-pool.network.write",
    "disk-cache-unkept-bytes",
];

fn disk_cache_traffic_totals(traffic: rtdb_read_tiers::disk_cache::DiskCacheTraffic) -> [u64; 4] {
    step::traffic(traffic.misses, traffic.network_read_bytes, traffic.network_write_bytes, traffic.unkept_bytes)
}

struct DiskCacheMetrics {
    cache: std::sync::Weak<DiskCache>,
    memory: Arc<MemoryBudget>,
    monotonic: Arc<dyn bijection_effects::Monotonic>,
    origin: bijection_effects::Tick,
    traffic: parking_lot::Mutex<[rtdb_telemetry::metrics::ObservedCounter; 4]>,
    _reservation: Arc<rtdb_budget::memory::MemoryReservation>,
}

pub(crate) fn register_disk_cache(registry: &Registry, cache: Arc<DiskCache>) -> Result<rtdb_observe::registry::MetricRegistration> {
    let reservation = registry.memory().reserve(step::reservation(step::Storage::Provider))?;
    let now = registry.now_ms();
    registry.register_provider(Arc::new(DiskCacheMetrics {
        cache: Arc::downgrade(&cache),
        memory: Arc::clone(registry.memory()),
        monotonic: Arc::clone(registry.monotonic()),
        origin: registry.origin(),
        traffic: parking_lot::Mutex::new([rtdb_telemetry::metrics::ObservedCounter::new(now); 4]),
        _reservation: reservation,
    }), rtdb_observe::registry::MetricScope::Process)
}

impl DiskCacheMetrics {
    fn rows(&self, sample: step::Sample) -> Result<rtdb_observe::CatalogRows<rtdb_observe::CatalogMetric>> {
        let reservation = self.memory.reserve(step::reservation(step::Storage::Rows))?;
        let Some(cache) = self.cache.upgrade() else {
            return Ok(rtdb_observe::CatalogRows::new(Vec::new(), reservation));
        };
        let stats = cache.stats();
        let (used, free, maximum) = step::gauge_values(stats.maximum_bytes, stats.used_bytes);
        let mut rows: Vec<_> = [
            ("disk-cache.usedBytes", used as f64),
            ("disk-cache.freeBytes", free as f64),
            ("disk-cache.maxSizeBytes", maximum as f64),
        ]
        .into_iter()
        .map(|(name, value)| rtdb_observe::CatalogMetric::Gauge {
            name: name.into(),
            tags: std::collections::BTreeMap::new(),
            unit: Some(rtdb_observe::CatalogMetricUnit::Bytes),
            value,
        })
        .collect();
        let now = step::elapsed_ms(self.monotonic.now().saturating_duration_since(self.origin).as_millis());
        let step = step::step_sample(sample);
        let mut traffic = self.traffic.lock();
        for ((name, counter), total) in DISK_CACHE_TRAFFIC.into_iter().zip(traffic.iter_mut()).zip(disk_cache_traffic_totals(cache.traffic())) {
            counter.observe(total);
            rows.push(rtdb_observe::CatalogMetric::Counter {
                name: name.into(),
                tags: std::collections::BTreeMap::new(),
                count: counter.value(now, step),
            });
        }
        Ok(rtdb_observe::CatalogRows::new(rows, reservation))
    }
}

#[async_trait::async_trait]
impl rtdb_observe::CatalogMetrics for DiskCacheMetrics {
    fn metrics(&self) -> Result<rtdb_observe::CatalogRows<rtdb_observe::CatalogMetric>> { self.rows(step::Sample::Live) }

    fn roll_step(&self, now_ms: i64, closing: bool) {
        let totals = self.cache.upgrade().map(|cache| disk_cache_traffic_totals(cache.traffic()));
        let totals = step::observations(totals);
        for (counter, total) in self.traffic.lock().iter_mut().zip(totals) {
            if let Some(total) = total { counter.observe(total); }
            counter.poll(now_ms, closing);
        }
    }

    async fn sample_step(&self) -> Result<rtdb_observe::CatalogRows<rtdb_observe::CatalogMetric>> { self.rows(step::Sample::Step) }
}

pub(crate) fn reclaim_incidents(registry: &Registry) -> Result<Arc<dyn rtdb_observe::IncidentSink>> {
    registry.register_incidents(
        rtdb_reclaim::physical::METRICS.into_iter().chain(rtdb_writer::incidents::METRICS)
            .chain(rtdb_maintenance::incidents::REWRITE_METRICS).chain(rtdb_maintenance::incidents::PLANNING_METRICS)
            .chain(rtdb_cell::agent::key_watch::METRICS)
            .chain(rtdb_cell::damaged_receipts::METRICS).chain(rtdb_cell::maintenance::executor::METRICS).chain(rtdb_cell::agent::METRICS)
            .chain(rtdb_cell::head_access::ended::METRICS).chain(rtdb_cell::lifecycle::seats::refused_open::METRICS).chain(rtdb_unit_store::damaged::METRICS),
    )
}

fn disk_error(error: std::io::Error) -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::from_code(crate::errors::DISK_CACHE, error.to_string())
}
