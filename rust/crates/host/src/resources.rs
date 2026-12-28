#[path = "resources_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod resources_step;
use resources_step as step;

use std::sync::Arc;
use rtdb_budget::memory::MemoryBudget;
use rtdb_telemetry::metrics::Registry;
use rtdb_value::error::Result;
use rtdb_read_tiers::DiskCache;
use rtdb_keys::keyrings::custody_error;

use crate::config::NodeConfiguration;
use rtdb_cell_custody::second_key_bucket::SecondKeyBucket;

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

/// A key home that a node uses, and the state of its second bucket.
#[derive(Clone)]
pub struct NodeKeyHome {
    pub repairs: Arc<dyn rtdb_keys::custody::RepairStats>,
    pub second: Arc<SecondKeyBucket>,
}

/// The two key buckets of one key home, which opens when it is first used.
#[derive(Clone)]
struct KeyBuckets<H> {
    effects: rtdb_effects::Effects,
    domain: rtdb_domain::storage_domain::StorageDomain,
    home: Arc<tokio::sync::OnceCell<H>>,
    primary: Arc<dyn bijection_object_store::Bucket>,
    secondary: Arc<SecondKeyBucket>,
    medium: rtdb_keys::keyrings::HomeMedium,
}

impl<H> KeyBuckets<H> {
    fn new(
        domain: rtdb_domain::storage_domain::StorageDomain,
        primary: Arc<dyn bijection_object_store::Bucket>,
        secondary: Arc<dyn bijection_object_store::Bucket>,
        medium: rtdb_keys::keyrings::HomeMedium,
        effects: &rtdb_effects::Effects,
    ) -> Self {
        let secondary = Arc::new(SecondKeyBucket::new(secondary, Arc::clone(effects.monotonic())));
        Self { effects: effects.clone(), domain, home: Arc::default(), primary, secondary, medium }
    }

    /// Every service of the key home reaches the second bucket through here, so each of their requests is seen.
    fn secondary(&self) -> Arc<dyn bijection_object_store::Bucket> {
        Arc::clone(&self.secondary) as Arc<dyn bijection_object_store::Bucket>
    }
}

impl KeyBuckets<logkeeper_segment_keys::SegmentKeyHome> {
    async fn segment_home(&self) -> Result<&logkeeper_segment_keys::SegmentKeyHome> {
        self.home.get_or_try_init(|| async {
            let secondary = self.secondary();
            self.medium.check_open(self.primary.as_ref(), secondary.as_ref(), self.effects.monotonic().as_ref()).await
                .map_err(|error| custody_error("log key home", error))?;
            logkeeper_segment_keys::SegmentKeyHome::open(
                self.domain.as_str(), Arc::clone(&self.primary), secondary, rtdb_keys::custody::SERVING_LOG, rtdb_keys::keyrings::key_runtime(&self.effects),
            ).await.map_err(|error| custody_error("log key home", error))
        }).await
    }
}

impl KeyBuckets<Arc<rtdb_keys::keyrings::PublicationKeyHome>> {
    async fn home(&self) -> Result<&Arc<rtdb_keys::keyrings::PublicationKeyHome>> {
        self.home.get_or_try_init(|| async {
            rtdb_keys::keyrings::PublicationKeyHome::open_on(
                self.domain.as_str(), Arc::clone(&self.primary), self.secondary(), &self.medium, rtdb_keys::keyrings::key_runtime(&self.effects),
            )
                .await.map(Arc::new).map_err(|error| custody_error("domain key home", error))
        }).await
    }

    /// The home with what this process sees of its second bucket.
    async fn node_home(&self) -> Result<NodeKeyHome> {
        Ok(NodeKeyHome { repairs: self.home().await?.storage().clone(), second: Arc::clone(&self.secondary) })
    }
}

/// The key home of a storage domain's log: Logkeeper's own two key buckets and KMS key. The segment keys and the pools' keys
/// that wrap them lie there and no key of RTDB's does, so the keepers hold no right on [`KeyHomeMedia`]. Only a process that
/// seals or opens log records opens it.
#[derive(Clone)]
pub struct LogKeyMedia {
    buckets: KeyBuckets<logkeeper_segment_keys::SegmentKeyHome>,
    kms: Arc<rtdb_keys::custody::DomainKey>,
}

struct PoolGenerations(Arc<logkeeper_segment_keys::SegmentKeys>);

#[async_trait::async_trait]
impl rtdb_cell_custody::pool_kek::key_home::PoolKeyGenerations for PoolGenerations {
    async fn newest(&self, pool: &str) -> Result<u32> {
        self.0.group_kek_generation(pool).await.map_err(|error| custody_error(pool, error))
    }

    async fn rotate(&self, pool: &str, from: u32) -> Result<rtdb_keys::custody::PoolRotation> {
        self.0.rotate_group_kek(pool, from).await.map(Into::into).map_err(|error| custody_error(pool, error))
    }
}

impl LogKeyMedia {
    /// Share the log client's generation cache so a rotation takes effect on its next seal.
    pub fn pool_keks(keys: Arc<logkeeper_segment_keys::SegmentKeys>) -> Arc<dyn rtdb_cell_registers::pool_kek::PoolKeks> {
        Arc::new(rtdb_cell_custody::pool_kek::key_home::KeyHomePoolKeks(PoolGenerations(keys)))
    }

    /// The key home of `domain`'s log over its two key buckets, what `medium` says of them, and its KMS.
    pub fn new(
        domain: rtdb_domain::storage_domain::StorageDomain,
        primary: Arc<dyn bijection_object_store::Bucket>,
        secondary: Arc<dyn bijection_object_store::Bucket>,
        medium: rtdb_keys::keyrings::HomeMedium,
        kms: Arc<rtdb_keys::custody::DomainKey>,
        effects: &rtdb_effects::Effects,
    ) -> Self {
        Self { buckets: KeyBuckets::new(domain, primary, secondary, medium, effects), kms }
    }

    /// The key home of a node, with what this process sees of its second bucket.
    pub async fn node_home(&self) -> Result<NodeKeyHome> {
        Ok(NodeKeyHome { repairs: self.buckets.segment_home().await?.home().clone(), second: Arc::clone(&self.buckets.secondary) })
    }

    /// The per-segment data keys `K_S` the log client seals the pool's records under, wrapped under the pool's KEK in
    /// this key home (IDEAL §0.1).
    pub async fn segment_keys(&self) -> Result<Arc<logkeeper_segment_keys::SegmentKeys>> {
        let segments = self.buckets.segment_home().await?.clone();
        Ok(Arc::new(logkeeper_segment_keys::SegmentKeys::new(segments, self.kms.clone())))
    }
}

/// A storage domain's key home: its two key buckets and its KMS. Every key-home service of RTDB in the domain (lineage keys,
/// due signing keys, session-state keys) opens over the same media. The segment keys of the log are in [`LogKeyMedia`].
/// `rtdb-deploy` opens a real key home; memory media hold a memory one.
#[derive(Clone)]
pub struct KeyHomeMedia {
    buckets: KeyBuckets<Arc<rtdb_keys::keyrings::PublicationKeyHome>>,
    kms: Arc<rtdb_keys::custody::DomainKey>,
}

impl KeyHomeMedia {
    /// The key home of `domain` over its two key buckets, what `medium` says of them, and its KMS.
    pub fn new(
        domain: rtdb_domain::storage_domain::StorageDomain,
        primary: Arc<dyn bijection_object_store::Bucket>,
        secondary: Arc<dyn bijection_object_store::Bucket>,
        medium: rtdb_keys::keyrings::HomeMedium,
        kms: Arc<rtdb_keys::custody::DomainKey>,
        effects: &rtdb_effects::Effects,
    ) -> Self {
        Self { buckets: KeyBuckets::new(domain, primary, secondary, medium, effects), kms }
    }

    /// The storage domain this key home keeps the keys of.
    pub fn domain(&self) -> &rtdb_domain::storage_domain::StorageDomain { &self.buckets.domain }

    /// The key home of a node, with what this process sees of its second bucket.
    pub async fn node_home(&self) -> Result<NodeKeyHome> { self.buckets.node_home().await }

    /// The due-ticket signing keys of `cell`'s `pool`, kept in this key home.
    pub fn due_signing_keys(&self, cell: &str, pool: &str) -> Result<rtdb_cell_custody::due_signing::DueSigningCustody> {
        let domain = rtdb_domain::names::DomainName::try_from(self.domain().as_str().to_owned())?;
        let cell = rtdb_domain::names::CellName::try_from(cell.to_owned())?;
        let pool = rtdb_domain::names::PoolName::try_from(pool.to_owned())?;
        let keys = rtdb_keys::pool_keys::PoolKeys::new(
            &rtdb_keys::pool_keys::POOL_SIGNER,
            &domain, &cell, &pool, Arc::clone(&self.buckets.primary), self.buckets.secondary(), self.kms.clone(),
            rtdb_keys::keyrings::key_runtime(&self.buckets.effects),
        );
        Ok(rtdb_cell_custody::due_signing::DueSigningCustody::new(keys))
    }

    /// The session-state keys of `cell`'s `pool`, kept in this key home.
    pub fn session_state_keys(&self, cell: &str, pool: &str) -> Result<rtdb_keys::session_state::SessionStateKeys> {
        let domain = rtdb_domain::names::DomainName::try_from(self.domain().as_str().to_owned())?;
        let cell = rtdb_domain::names::CellName::try_from(cell.to_owned())?;
        let pool = rtdb_domain::names::PoolName::try_from(pool.to_owned())?;
        Ok(rtdb_keys::session_state::SessionStateKeys::new(
            &domain, &cell, &pool, Arc::clone(&self.buckets.primary), self.buckets.secondary(), self.kms.clone(),
            rtdb_keys::keyrings::key_runtime(&self.buckets.effects),
        ))
    }

    /// The keyrings of `scope`'s pool: each database's lineage secret, wrapped under the pool's KEK in this key home.
    pub async fn keyrings(&self, scope: &rtdb_identity_records::PoolAddress) -> Result<Arc<rtdb_keys::keyrings::UnitKeyrings>> {
        let clock = rtdb_keys::keyrings::key_lease_time(&rtdb_keys::keyrings::key_runtime(&self.buckets.effects));
        let lineages = rtdb_keys::pool_lineage::PoolLineageKms::open(
            Arc::clone(self.buckets.home().await?), scope.to_string(), self.kms.clone(), Arc::clone(&clock),
        ).map_err(|error| custody_error(scope.to_string(), error))?;
        Ok(Arc::new(rtdb_keys::keyrings::UnitKeyrings::with_clock(lineages, clock)))
    }
}

fn disk_error(error: std::io::Error) -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::from_code(crate::errors::DISK_CACHE, error.to_string())
}
