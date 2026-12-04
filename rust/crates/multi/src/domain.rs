//! The storage domain a placed node's databases live in (SPEC §5.7–§5.9).

#[cfg(feature = "s3")]
pub use storage::domain_storage;

#[cfg(feature = "s3")]
mod storage {
    use std::{collections::BTreeMap, sync::Arc, time::Duration};

    use rtdb_writer::{DomainOptions, DomainStorage};
    use rtdb_keys::storage::crypt::lineage_secrets::KeyHomeLineageSecrets;
    use rtdb_erasure::ByReachability;
    use rtdb_fold::meta::{erase_inflight::ERASE_REWRITE_BOUND, erase_inflight::EraseInflight};
    use rtdb_fold::table_catalog::Limits;
    use rtdb_fold::meta::FoldMetaLimits;
    use rtdb_keys::storage::{IoRegion, ObjectStore};
    use rtdb_store_fs::LocalStore;
    use rtdb_keys::storage::disk_cache::DiskCache;
    use rtdb_keys::storage::plaintext_cache::{PlaintextCache, PlaintextCacheConfig, SpillConfig, SystemPageLock};
    use rtdb_types::store::ObjectKey;
    use rtdb_types::{Anomaly, LineageSecrets, MemoryBudget, Result, Timestamp};

    use crate::config::{CloudObjects, DomainObjects, NodeConfiguration};

    const CLOCK_DRIFT_MICROS: i64 = 250_000;
    const LIMITS: Limits = Limits { unpublished_bytes: 256 << 20, l0_files_per_table: 16 };
    const FLUSH_MAX_AGE: Duration = Duration::from_secs(60);
    const NOTICE_CADENCE: Duration = Duration::from_secs(60 * 60);
    const CATALOG_CACHE_BYTES: u64 = 64 << 20;
    const BUFFER_BYTES: usize = 256 << 20;

    /// The storage domain named by `configuration`'s `domainStorage` section, for a node of `scope`'s pool.
    /// Its databases charge their memory to a scope of the node's `memory`. With `cache`, the node's or worker's disk
    /// cache, its immutable objects are read from that cache, then from the zone peer the cache consults, then from storage.
    /// Each database derives its iids from its fork family's lineage secret, from the domain's key home; its log records
    /// are sealed by Logkeeper's client under each segment's own key `K_S`.
    pub async fn domain_storage(
        configuration: &NodeConfiguration, scope: &rtdb_identity::Scope, memory: &Arc<MemoryBudget>,
        cache: Option<&Arc<DiskCache>>, runtime_clock: &'static dyn rtdb_types::HostClock,
        open_cloud_objects: impl AsyncFnOnce(&CloudObjects, &ObjectKey, Arc<IoRegion>) -> Result<Arc<dyn ObjectStore>>,
    ) -> Result<DomainStorage> {
        let settings = configuration.domain_storage.as_ref().ok_or_else(|| {
            Anomaly::incorrect("rtdb.multi/domain-storage", "A placed node requires a domainStorage section")
        })?;
        let domain = settings.domain.clone();
        tracing::info!(cell = %scope.cell, pool = %scope.pool, %domain, "Opening the pool's storage domain");
        let store: Arc<dyn ObjectStore> = match &settings.objects {
            DomainObjects::Files(directory) => Arc::new(LocalStore::open(directory.join("objects").join(domain.as_str()), runtime_clock)?),
            DomainObjects::S3 { bucket, prefix } => {
                let aws = aws_config::defaults(aws_config::BehaviorVersion::latest()).load().await;
                let mut objects = rtdb_s3::S3Config::new(bucket.clone());
                objects.prefix = prefix.clone();
                objects.region = aws.region().map(|region| region.as_ref().to_owned());
                objects.open(&ObjectKey::new(format!("data/{domain}"))?, &BTreeMap::<String, rtdb_s3::S3Credentials>::new(), IoRegion::new()).await?
            }
            DomainObjects::Cloud(objects) => {
                open_cloud_objects(objects, &ObjectKey::new(format!("data/{domain}"))?, IoRegion::new()).await?
            }
        };
        let keys = crate::resources::domain_key_service(settings).await?;
        let keyrings = crate::resources::domain_keyrings(settings, scope).await?;
        let lineage_secrets: Arc<dyn LineageSecrets> = Arc::new(KeyHomeLineageSecrets::new(Arc::clone(&store), Arc::clone(keyrings.lineages())));
        let clock: Arc<dyn Fn() -> Timestamp + Send + Sync> = Arc::new(move || rtdb_session::auth::Clock::now(&runtime_clock));
        let options = DomainOptions {
            runtime_clock,
            drift_micros: CLOCK_DRIFT_MICROS,
            limits: LIMITS,
            fold_meta_limits: FoldMetaLimits::default(),
            flush_max_age: FLUSH_MAX_AGE,
            cache_bytes: CATALOG_CACHE_BYTES,
            memory: memory.scope(),
            buffer_bytes: BUFFER_BYTES,
            clock,
            disposal_pace: settings.collection_interval,
            artefact_kinds: crate::node_assembly::default_artefact_kinds(crate::node_assembly::SearchFileFormat::default()),
            search_audit: Arc::new(rtdb_search::SearchRunAudit),
            read_cache: cache.cloned(),
            plaintext_cache: plaintext_cache(settings, memory)?,
            lineage_secrets,
            adapter_erasure: Arc::new(rtdb_erasure::OrderedAdapterErasure),
            erase_backlog: rtdb_writer::DEFAULT_ERASE_BACKLOG,
            erase_ledger_bytes: rtdb_writer::DEFAULT_ERASE_LEDGER_BYTES,
            erase_audit_pages: rtdb_writer::DEFAULT_ERASE_AUDIT_PAGES,
            adapter_receipt_retention: rtdb_writer::DEFAULT_ADAPTER_RECEIPT_RETENTION,
            erase_inflight: EraseInflight::new(settings.erase_inflight, ERASE_REWRITE_BOUND)?,
        };
        DomainStorage::new(domain, store, Arc::new(keys), keyrings, options, Arc::new(ByReachability))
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
