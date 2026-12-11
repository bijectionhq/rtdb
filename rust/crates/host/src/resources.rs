use std::sync::Arc;
use rtdb_budget::memory::MemoryBudget;
use rtdb_metrics::Registry;
use rtdb_value::error::Result;
use rtdb_read_tiers::DiskCache;

use crate::config::NodeConfiguration;

/// Passive due adapter over the same source-kind registry the node uses for ingestion.
#[cfg(feature = "multi")]
pub struct SourceDues(pub Arc<rtdb_source::SourceKinds>);

#[cfg(feature = "multi")]
#[async_trait::async_trait]
impl rtdb_cell::due_runner::SourceDuePort for SourceDues {
    async fn probe_source(
        &self,
        demand: &rtdb_source_state::SourceDemand,
    ) -> std::result::Result<rtdb_cell::due_runner::SourceProbeOutcome, rtdb_cell::due_runner::UpstreamOutage> {
        use rtdb_cell::due_runner::{SourceProbeOutcome, UpstreamOutage};
        use rtdb_source::ProbeOutcome;

        match self.0.probe(demand).await {
            Ok(ProbeOutcome::Pending) => Ok(SourceProbeOutcome::Pending),
            Ok(ProbeOutcome::Quiet) => Ok(SourceProbeOutcome::Quiet),
            Err(outage) => {
                let evidence = rtdb_source_state::Evidence::from(outage);
                Err(UpstreamOutage { site: evidence.site.to_string(), cause: evidence.detail.to_string() })
            }
        }
    }

    async fn release_lease(
        &self,
        pending: &rtdb_source_state::PendingRelease,
    ) -> std::result::Result<rtdb_cell::due_runner::LeaseReleaseOutcome, String> {
        use rtdb_cell::due_runner::LeaseReleaseOutcome;
        use rtdb_source::LeaseReleaseOutcome as Released;

        match self.0.release(pending).await {
            Ok(Released::Released) => Ok(LeaseReleaseOutcome::Released),
            Ok(Released::AlreadyGone) => Ok(LeaseReleaseOutcome::AlreadyGone),
            Ok(Released::StillHeld(evidence)) => Ok(LeaseReleaseOutcome::StillHeld { detail: evidence.to_string() }),
            Err(outage) => Err(outage.to_string()),
        }
    }
}

/// Opens the disk cache `config` names, with its metric registration; the caller closes the cache once its readers join.
pub(crate) fn open_disk_cache(
    config: &NodeConfiguration, memory: &Arc<MemoryBudget>, metrics: &Arc<Registry>, monotonic: Arc<dyn rtdb_effects::Monotonic>,
) -> Result<(Option<Arc<DiskCache>>, Vec<rtdb_metrics::MetricRegistration>)> {
    let Some(settings) = &config.disk_cache else { return Ok((None, Vec::new())) };
    std::fs::create_dir_all(&settings.path).map_err(disk_error)?;
    let capacity = match settings.maximum_bytes {
        Some(bytes) => bytes,
        None => (fs2::total_space(&settings.path).map_err(disk_error)? as f64 * settings.maximum_ratio) as u64,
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
    [traffic.misses, traffic.network_read_bytes, traffic.network_write_bytes, traffic.unkept_bytes]
}

struct DiskCacheMetrics {
    cache: std::sync::Weak<DiskCache>,
    memory: Arc<MemoryBudget>,
    monotonic: Arc<dyn rtdb_effects::Monotonic>,
    origin: rtdb_effects::Tick,
    traffic: parking_lot::Mutex<[rtdb_metrics::step::ObservedCounter; 4]>,
    _reservation: Arc<rtdb_budget::memory::MemoryReservation>,
}

fn register_disk_cache(registry: &Registry, cache: Arc<DiskCache>) -> Result<rtdb_metrics::MetricRegistration> {
    let reservation = registry.memory().reserve(512)?;
    let now = registry.now_ms();
    registry.register_provider(Arc::new(DiskCacheMetrics {
        cache: Arc::downgrade(&cache),
        memory: Arc::clone(registry.memory()),
        monotonic: Arc::clone(registry.monotonic()),
        origin: registry.origin(),
        traffic: parking_lot::Mutex::new([rtdb_metrics::step::ObservedCounter::new(now); 4]),
        _reservation: reservation,
    }), rtdb_metrics::MetricScope::Process)
}

impl DiskCacheMetrics {
    fn rows(&self, step: bool) -> Result<rtdb_observe::CatalogRows<rtdb_observe::CatalogMetric>> {
        let reservation = self.memory.reserve(4096)?;
        let Some(cache) = self.cache.upgrade() else {
            return Ok(rtdb_observe::CatalogRows::new(Vec::new(), reservation));
        };
        let stats = cache.stats();
        let free = i128::from(stats.maximum_bytes) - i128::from(stats.used_bytes);
        let mut rows: Vec<_> = [
            ("disk-cache.usedBytes", stats.used_bytes as f64),
            ("disk-cache.freeBytes", free as f64),
            ("disk-cache.maxSizeBytes", stats.maximum_bytes as f64),
        ]
        .into_iter()
        .map(|(name, value)| rtdb_observe::CatalogMetric::Gauge {
            name: name.into(),
            tags: std::collections::BTreeMap::new(),
            unit: Some(rtdb_observe::CatalogMetricUnit::Bytes),
            value,
        })
        .collect();
        let now = self.monotonic.now().saturating_duration_since(self.origin).as_millis().min(i64::MAX as u128) as i64;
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
    fn metrics(&self) -> Result<rtdb_observe::CatalogRows<rtdb_observe::CatalogMetric>> { self.rows(false) }

    fn roll_step(&self, now_ms: i64, closing: bool) {
        let totals = self.cache.upgrade().map(|cache| disk_cache_traffic_totals(cache.traffic()));
        for (index, counter) in self.traffic.lock().iter_mut().enumerate() {
            if let Some(totals) = totals { counter.observe(totals[index]); }
            counter.poll(now_ms, closing);
        }
    }

    async fn sample_step(&self) -> Result<rtdb_observe::CatalogRows<rtdb_observe::CatalogMetric>> { self.rows(true) }
}

/// The external source adapters compiled into this binary.
#[cfg(feature = "multi")]
pub fn default_source_kinds() -> Vec<Arc<dyn rtdb_source::SourceKind>> {
    // A node built without an adapter holds an empty registry: it refuses every bind as an uninstalled kind and marks
    // an inherited binding Unrunnable(KindNotInstalled) with one incident (Pass F §1.2, M7).
    #[allow(unused_mut)]
    let mut kinds: Vec<Arc<dyn rtdb_source::SourceKind>> = Vec::new();
    #[cfg(feature = "source-postgres")]
    kinds.push(Arc::new(rtdb_source_postgres::PostgresSourceKind));
    #[cfg(feature = "source-kafka")]
    kinds.push(Arc::new(rtdb_source_kafka::KafkaSourceKind));
    kinds
}

/// The external source runtime a Multi node installs, built as an immutable [`rtdb_source::SourceKinds`]
/// registry over the storage domain's key-home secret vault and the node's configured `egress` policy, raising its
/// incidents through the node's logged incident sink (Pass F §1.2, §1.4, §3.2, M1, M7).
#[cfg(feature = "multi")]
pub fn source_kinds(
    credentials: &Arc<dyn rtdb_keys::secret_vault::SecretVault>,
    effects: &rtdb_effects::Effects,
    egress: rtdb_outbound::EgressPolicy,
    network: Arc<dyn rtdb_net::Network>,
) -> Arc<rtdb_source::SourceKinds> {
    source_runtime_with(default_source_kinds(), credentials, effects, egress, network, logged_incidents())
}

/// Builds a [`rtdb_source::SourceKinds`] runtime from explicit source adapters and incident sink.
#[cfg(feature = "multi")]
pub(crate) fn source_runtime_with(
    kinds: Vec<Arc<dyn rtdb_source::SourceKind>>,
    credentials: &Arc<dyn rtdb_keys::secret_vault::SecretVault>,
    effects: &rtdb_effects::Effects,
    egress: rtdb_outbound::EgressPolicy,
    network: Arc<dyn rtdb_net::Network>,
    incidents: Arc<dyn rtdb_observe::IncidentSink>,
) -> Arc<rtdb_source::SourceKinds> {
    let registry = rtdb_source::SourceKinds::new(
        kinds,
        Arc::clone(effects.monotonic()),
        Arc::clone(effects.wall()),
        Arc::clone(effects.entropy()),
        incidents,
        Arc::new(rtdb_source::SecretVaultCredentials::new(Arc::clone(credentials))),
        rtdb_outbound::External::new(Arc::new(egress), network),
        Arc::new(rtdb_source::MapperRegistry::new(std::iter::empty())),
        rtdb_source::SupervisionPolicy::default(),
    );
    Arc::new(registry)
}

#[cfg(feature = "multi")]
pub(crate) fn reclaim_incidents(registry: &Registry) -> Result<Arc<dyn rtdb_observe::IncidentSink>> {
    registry.register_incidents(rtdb_erasure::incidents::METRICS.into_iter().chain(rtdb_writer::incidents::METRICS))
}

pub(crate) fn logged_incidents() -> Arc<dyn rtdb_observe::IncidentSink> {
    Arc::new(LoggedIncidents)
}

/// The node's incident sink (Pass G incident port): each incident is logged through `tracing` at error level with its
/// kind, code and database, which the node's log export carries to the operator.
struct LoggedIncidents;

impl rtdb_observe::IncidentSink for LoggedIncidents {
    fn record(&self, incident: rtdb_observe::Incident) {
        tracing::error!(
            kind = incident.kind, code = incident.code, database = incident.database.as_deref().unwrap_or("-"),
            "{}", incident.detail,
        );
    }
}

/// A storage domain's key home: its two key buckets and its KMS. Every key-home service of the domain (lineage keys,
/// due signing keys, source credentials, segment keys) opens over the same media. `rtdb-deploy` opens a real key home;
/// memory media hold a memory one.
#[cfg(feature = "multi")]
#[derive(Clone)]
pub struct KeyHomeMedia {
    domain: rtdb_keys::StorageDomain,
    home: Arc<tokio::sync::OnceCell<Arc<keyhome::KeyHome>>>,
    primary: Arc<dyn keyhome::KeyBucket>,
    secondary: Arc<dyn keyhome::KeyBucket>,
    kms: Arc<dyn keyhome::Kms>,
}

#[cfg(feature = "multi")]
impl KeyHomeMedia {
    /// The key home of `domain` over its two key buckets and its KMS.
    pub fn new(
        domain: rtdb_keys::StorageDomain,
        primary: Arc<dyn keyhome::KeyBucket>,
        secondary: Arc<dyn keyhome::KeyBucket>,
        kms: Arc<dyn keyhome::Kms>,
    ) -> Self {
        Self { domain, home: Arc::default(), primary, secondary, kms }
    }

    /// The storage domain this key home keeps the keys of.
    pub fn domain(&self) -> &rtdb_keys::StorageDomain { &self.domain }

    pub async fn home(&self) -> Result<Arc<keyhome::KeyHome>> {
        self.home.get_or_try_init(|| async {
            keyhome::KeyHome::open(self.domain.as_str(), Arc::clone(&self.primary), Arc::clone(&self.secondary))
                .await.map(Arc::new).map_err(key_home_error)
        }).await.cloned()
    }

    /// The source credentials kept in this key home.
    pub fn source_credentials(&self) -> Result<rtdb_keys::secret_vault::KeyHomeSecretVault> {
        rtdb_keys::secret_vault::KeyHomeSecretVault::new(
            self.domain.as_str(), Arc::clone(&self.primary), Arc::clone(&self.secondary), Arc::clone(&self.kms),
        )
    }

    /// The due-ticket signing keys of `cell`'s `pool`, kept in this key home.
    #[cfg(feature = "hosted")]
    pub fn due_signing_keys(&self, cell: &str, pool: &str) -> Result<crate::due_signing::DueSigningCustody> {
        let domain = rtdb_value::names::DomainName::try_from(self.domain.as_str().to_owned())?;
        let cell = rtdb_value::names::CellName::try_from(cell.to_owned())?;
        let pool = rtdb_value::names::PoolName::try_from(pool.to_owned())?;
        let keys = rtdb_unit_store::crypt::due_signing::DueSigningKeys::new(
            &domain, &cell, &pool, Arc::clone(&self.primary), Arc::clone(&self.secondary), Arc::clone(&self.kms),
        );
        Ok(crate::due_signing::DueSigningCustody::new(keys))
    }

    /// The session-state keys of `cell`'s `pool`, kept in this key home.
    #[cfg(feature = "hosted")]
    pub fn session_state_keys(&self, cell: &str, pool: &str) -> Result<rtdb_unit_store::crypt::session_state::SessionStateKeys> {
        let domain = rtdb_value::names::DomainName::try_from(self.domain.as_str().to_owned())?;
        let cell = rtdb_value::names::CellName::try_from(cell.to_owned())?;
        let pool = rtdb_value::names::PoolName::try_from(pool.to_owned())?;
        Ok(rtdb_unit_store::crypt::session_state::SessionStateKeys::new(
            &domain, &cell, &pool, Arc::clone(&self.primary), Arc::clone(&self.secondary), Arc::clone(&self.kms),
        ))
    }

    /// The keyrings of `scope`'s pool: each database's lineage secret, wrapped under the pool's KEK in this key home.
    pub async fn keyrings(&self, scope: &rtdb_identity::PoolAddress) -> Result<Arc<rtdb_unit_store::keyrings::UnitKeyrings>> {
        let lineages = rtdb_keys::pool_lineage::PoolLineageKms::open(
            self.home().await?, scope.to_string(), Arc::clone(&self.primary), Arc::clone(&self.secondary), Arc::clone(&self.kms),
        ).map_err(key_home_error)?;
        Ok(Arc::new(rtdb_unit_store::keyrings::UnitKeyrings::new(lineages)))
    }

    /// The per-segment data keys `K_S` the log client seals the pool's records under, wrapped under the pool's KEK in
    /// this key home (IDEAL §0.1).
    pub async fn segment_keys(&self) -> Result<Arc<keyhome::SegmentKeys>> {
        Ok(Arc::new(keyhome::SegmentKeys::new(self.home().await?, Arc::clone(&self.kms))))
    }
}

#[cfg(feature = "multi")]
fn key_home_error(error: keyhome::Error) -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::from_code(crate::errors::KEY_HOME, format!("The domain's key home does not open: {error}"))
}

fn disk_error(error: std::io::Error) -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::from_code(crate::errors::DISK_CACHE, error.to_string())
}
