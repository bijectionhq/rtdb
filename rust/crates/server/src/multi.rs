//! The storage domain a placed node's databases live in (SPEC §5.7–§5.9).

#[cfg(feature = "s3")]
pub use storage::domain_storage;

#[cfg(feature = "s3")]
mod storage {
    use std::{collections::BTreeMap, sync::Arc, time::Duration};

    use rtdb_crypt::{BucketKeyService, Medium, bucket::aws::{KmsDomainKey, S3KeyBucket}};
    use rtdb_db::{DomainOptions, DomainStorage, StampSource};
    use rtdb_index::{catalog::Limits, fold_meta::FoldMetaLimits};
    use rtdb_storage::{IoRegion, ObjectKey, cache::BufferPool};
    use rtdb_types::{Anomaly, MemoryBudget, Result, Timestamp};

    use crate::config::{KeyServiceSettings, NodeConfiguration};

    const CLOCK_DRIFT_MICROS: i64 = 250_000;
    const LIMITS: Limits = Limits { unannounced_bytes: 256 << 20, l0_files_per_table: 16 };
    const FLUSH_MAX_AGE: Duration = Duration::from_secs(60);
    const DATABASE_CACHE_BYTES: u64 = 64 << 20;
    const BUFFER_BYTES: usize = 256 << 20;

    /// The storage domain named by `configuration`'s `domainStorage` section, for a node of `scope`'s pool.
    pub async fn domain_storage(
        configuration: &NodeConfiguration, scope: &rtdb_identity::Scope, stamps: Arc<dyn StampSource>,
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
        let keys = BucketKeyService::open(
            domain.clone(),
            medium(&aws, &settings.key_service, &settings.key_service.primary_bucket),
            medium(&aws, &settings.key_service, &settings.key_service.replica_bucket),
        ).await?;
        let limit = crate::cli::memory_limit(&|name| std::env::var(name).ok())?;
        let options = DomainOptions {
            drift_micros: CLOCK_DRIFT_MICROS,
            limits: LIMITS,
            fold_meta_limits: FoldMetaLimits::default(),
            flush_max_age: FLUSH_MAX_AGE,
            cache_bytes: DATABASE_CACHE_BYTES,
            memory: MemoryBudget::new(configuration.node_options(limit)?.execution_memory_bytes),
            buffers: Arc::new(BufferPool::new(Arc::clone(&store), BUFFER_BYTES)),
            clock: Arc::new(|| Timestamp(chrono::Utc::now().timestamp_micros())),
            stamps,
            collection_grace: settings.collection_grace,
        };
        Ok(DomainStorage::new(domain, store, Arc::new(keys), options))
    }

    fn medium(aws: &aws_config::SdkConfig, keys: &KeyServiceSettings, bucket: &str) -> Medium {
        Medium {
            bucket: Arc::new(S3KeyBucket::new(aws_sdk_s3::Client::new(aws), bucket)),
            key: Arc::new(KmsDomainKey::new(aws_sdk_kms::Client::new(aws), keys.kms_key_arn.clone())),
        }
    }
}
