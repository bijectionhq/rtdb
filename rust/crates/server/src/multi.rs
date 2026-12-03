//! The storage domain a placed node's databases live in (SPEC §5.7–§5.9).

#[cfg(feature = "s3")]
pub use storage::{domain_storage, observed_domain_storage};

#[cfg(feature = "s3")]
mod storage {
    use std::{collections::BTreeMap, sync::Arc, time::Duration};

    use rtdb_db::{DomainOptions, DomainStorage, ErasureObserver};
    use rtdb_index::{catalog::Limits, fold_meta::FoldMetaLimits};
    use rtdb_storage::{
        IoRegion, ObjectKey, disk_cache::DiskCache,
        sealing::plaintext_cache::{PlaintextCache, PlaintextCacheConfig, SpillConfig, SystemPageLock},
    };
    use rtdb_types::{Anomaly, LineageSecrets, MemoryBudget, Result, Timestamp};

    use crate::config::NodeConfiguration;

    const CLOCK_DRIFT_MICROS: i64 = 250_000;
    const LIMITS: Limits = Limits { unannounced_bytes: 256 << 20, l0_files_per_table: 16 };
    const FLUSH_MAX_AGE: Duration = Duration::from_secs(60);
    const NOTICE_CADENCE: Duration = Duration::from_secs(60 * 60);
    const DATABASE_CACHE_BYTES: u64 = 64 << 20;
    const BUFFER_BYTES: usize = 256 << 20;

    /// The storage domain named by `configuration`'s `domainStorage` section, for a node of `scope`'s pool.
    /// Its databases charge their memory to a scope of the node's `memory`. With `cache`, the node's or worker's disk
    /// cache, its immutable objects are read from that cache, then from the zone peer the cache consults, then from S3.
    /// Each database derives its iids from the secret `lineage_secrets` gives it.
    pub async fn domain_storage(
        configuration: &NodeConfiguration, scope: &rtdb_identity::Scope, memory: &Arc<MemoryBudget>,
        cache: Option<&Arc<DiskCache>>, lineage_secrets: Arc<dyn LineageSecrets>,
    ) -> Result<DomainStorage> {
        open(configuration, scope, memory, None, cache, lineage_secrets).await
    }

    /// [`domain_storage`] for a node whose holders destroy key generations, telling `erasure_observer` (the serving
    /// node's `Node::erasure_observer`) of each incarnation an erasure deadline leaves unreadable.
    pub async fn observed_domain_storage(
        configuration: &NodeConfiguration, scope: &rtdb_identity::Scope, memory: &Arc<MemoryBudget>,
        erasure_observer: Arc<dyn ErasureObserver>, cache: Option<&Arc<DiskCache>>, lineage_secrets: Arc<dyn LineageSecrets>,
    ) -> Result<DomainStorage> {
        open(configuration, scope, memory, Some(erasure_observer), cache, lineage_secrets).await
    }

    async fn open(
        configuration: &NodeConfiguration, scope: &rtdb_identity::Scope, memory: &Arc<MemoryBudget>,
        erasure_observer: Option<Arc<dyn ErasureObserver>>, cache: Option<&Arc<DiskCache>>,
        lineage_secrets: Arc<dyn LineageSecrets>,
    ) -> Result<DomainStorage> {
        let settings = configuration.domain_storage.as_ref().ok_or_else(|| {
            Anomaly::incorrect("rtdb.multi/domain-storage", "A placed node requires a domainStorage section")
        })?;
        let domain = settings.domain.clone();
        tracing::info!(cell = %scope.cell, pool = %scope.pool, %domain, "Opening the pool's storage domain");
        let aws = aws_config::defaults(aws_config::BehaviorVersion::latest()).load().await;
        let mut objects = rtdb_s3::S3Config::new(settings.bucket.clone());
        objects.prefix = settings.prefix.clone();
        objects.region = aws.region().map(|region| region.as_ref().to_owned());
        let store = objects.open(&ObjectKey::new(format!("data/{domain}"))?, &BTreeMap::<String, rtdb_s3::S3Credentials>::new(), IoRegion::new()).await?;
        let keys = crate::resources::domain_key_service(settings).await?;
        let options = DomainOptions {
            drift_micros: CLOCK_DRIFT_MICROS,
            limits: LIMITS,
            fold_meta_limits: FoldMetaLimits::default(),
            flush_max_age: FLUSH_MAX_AGE,
            cache_bytes: DATABASE_CACHE_BYTES,
            memory: memory.scope(),
            buffer_bytes: BUFFER_BYTES,
            clock: Arc::new(|| Timestamp(chrono::Utc::now().timestamp_micros())),
            disposal_pace: settings.collection_interval,
            notice_cadence: NOTICE_CADENCE,
            retired_generation_grace: settings.retired_generation_grace,
            artefact_kinds: rtdb_node::default_artefact_kinds(rtdb_node::SearchFileFormat::default()),
            erasure_observer,
            read_cache: cache.cloned(),
            plaintext_cache: plaintext_cache(settings, memory)?,
            lineage_secrets,
        };
        DomainStorage::new(domain, store, Arc::new(keys), options)
    }

    /// The plaintext cache `settings` configure, charged to `memory`; `None` where none is configured or the node
    /// may not run one (DEC-E6), which `PlaintextCache::enable` warns of.
    fn plaintext_cache(
        settings: &crate::config::DomainStorageSettings, memory: &Arc<MemoryBudget>,
    ) -> Result<Option<Arc<PlaintextCache>>> {
        let Some(cache) = &settings.plaintext_cache else { return Ok(None) };
        let config = PlaintextCacheConfig {
            memory_bytes: cache.memory_bytes,
            spill: cache.spill_path.clone().map(|directory| SpillConfig { directory, bytes: cache.spill_bytes }),
            swap_encrypted: cache.swap_encrypted,
        };
        Ok(PlaintextCache::enable(&config, memory.scope(), Arc::new(SystemPageLock))?)
    }
}
