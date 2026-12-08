use std::sync::Arc;
use rtdb_budget::memory::MemoryBudget;
use rtdb_metrics::Registry;
use rtdb_value::error::Result;
use rtdb_read_tiers::DiskCache;

use crate::config::NodeConfiguration;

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
    }))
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

/// The external source runtime a Multi node installs, built as an immutable [`rtdb_source::SourceKinds`]
/// registry over the storage domain's key-home secret vault and the node's configured `egress` policy, raising its
/// incidents through the node's logged incident sink (Pass F §1.2, §1.4, §3.2, M1, M7).
#[cfg(feature = "multi")]
pub fn source_kinds(
    credentials: &Arc<dyn rtdb_keys::secret_vault::SecretVault>,
    effects: &rtdb_effects::Effects,
    egress: rtdb_outbound::EgressPolicy,
) -> Arc<dyn rtdb_tx::ingest::SourceRuntime> {
    #[cfg(any(feature = "source-postgres", feature = "source-kafka"))]
    {
        let mut kinds: Vec<Arc<dyn rtdb_source::SourceKind>> = Vec::new();
        #[cfg(feature = "source-postgres")]
        kinds.push(Arc::new(rtdb_source_postgres::PostgresSourceKind));
        #[cfg(feature = "source-kafka")]
        kinds.push(Arc::new(rtdb_source_kafka::KafkaSourceKind));
        let registry = rtdb_source::SourceKinds::new(
            kinds,
            Arc::clone(effects.monotonic()),
            Arc::clone(effects.wall()),
            Arc::clone(effects.entropy()),
            Arc::new(LoggedIncidents),
            Arc::new(rtdb_source::SecretVaultCredentials::new(Arc::clone(credentials))),
            rtdb_outbound::OutboundConnector::new(Arc::new(egress)),
            Arc::new(rtdb_source::MapperRegistry::new(std::iter::empty())),
            rtdb_source::SupervisionPolicy::default(),
        );
        Arc::new(registry)
    }
    #[cfg(not(any(feature = "source-postgres", feature = "source-kafka")))]
    {
        let _ = (credentials, effects, egress);
        Arc::new(rtdb_tx::ingest::NoopSourceRuntime)
    }
}

/// The node's incident sink (Pass G incident port): each incident is logged through `tracing` at error level with its
/// kind, code and database, which the node's log export carries to the operator.
#[cfg(any(feature = "source-postgres", feature = "source-kafka"))]
struct LoggedIncidents;

#[cfg(any(feature = "source-postgres", feature = "source-kafka"))]
impl rtdb_observe::IncidentSink for LoggedIncidents {
    fn record(&self, incident: rtdb_observe::Incident) {
        tracing::error!(
            kind = incident.kind, code = incident.code, database = incident.database.as_deref().unwrap_or("-"),
            "{}", incident.detail,
        );
    }
}

/// The source credentials kept in the key home of `settings`' storage domain.
#[cfg(feature = "multi")]
pub async fn domain_source_credentials(settings: &crate::config::DomainStorageSettings) -> Result<rtdb_keys::secret_vault::KeyHomeSecretVault> {
    KeyHomeMedia::of(settings).await?.source_credentials()
}

/// A storage domain's key home: its two key buckets and its KMS. Every key-home service of the domain (lineage keys,
/// due signing keys, source credentials, segment keys) opens over the same media.
#[cfg(feature = "multi")]
#[derive(Clone)]
pub struct KeyHomeMedia {
    pub(crate) domain: rtdb_unit_store::crypt::StorageDomain,
    pub(crate) primary: Arc<dyn keyhome::KeyBucket>,
    pub(crate) secondary: Arc<dyn keyhome::KeyBucket>,
    pub(crate) kms: Arc<dyn keyhome::Kms>,
}

#[cfg(feature = "multi")]
impl KeyHomeMedia {
    /// The key home of the storage domain `configuration`'s `domainStorage` section names.
    pub async fn open(configuration: &NodeConfiguration) -> Result<Self> {
        let settings = configuration.domain_storage.as_ref().ok_or_else(|| rtdb_value::error::Anomaly::incorrect(
            "rtdb.multi/domain-storage", "A process over a storage domain requires a domainStorage section"))?;
        Self::of(settings).await
    }

    /// The key home `settings`' key service names: S3 buckets with KMS clients for each key's region, or directories
    /// under one local path.
    async fn of(settings: &crate::config::DomainStorageSettings) -> Result<Self> {
        let (primary, secondary, kms) = domain_key_media(settings).await?;
        Ok(Self { domain: settings.domain.clone(), primary, secondary, kms })
    }

    /// The source credentials kept in this key home.
    pub(crate) fn source_credentials(&self) -> Result<rtdb_keys::secret_vault::KeyHomeSecretVault> {
        rtdb_keys::secret_vault::KeyHomeSecretVault::new(
            self.domain.as_str(), Arc::clone(&self.primary), Arc::clone(&self.secondary), Arc::clone(&self.kms),
        )
    }

    /// The due-ticket signing keys of `cell`'s `pool`, kept in this key home.
    #[cfg(feature = "hosted")]
    pub(crate) fn due_signing_keys(&self, cell: &str, pool: &str) -> Result<rtdb_unit_store::crypt::due_signing::DueSigningKeys> {
        let domain = rtdb_value::names::DomainName::try_from(self.domain.as_str().to_owned())?;
        let cell = rtdb_value::names::CellName::try_from(cell.to_owned())?;
        let pool = rtdb_value::names::PoolName::try_from(pool.to_owned())?;
        Ok(rtdb_unit_store::crypt::due_signing::DueSigningKeys::new(
            &domain, &cell, &pool, Arc::clone(&self.primary), Arc::clone(&self.secondary), Arc::clone(&self.kms),
        ))
    }

    /// The keyrings of `scope`'s pool: each database's lineage secret, wrapped under the pool's KEK in this key home.
    pub(crate) async fn keyrings(&self, scope: &rtdb_identity::PoolAddress) -> Result<Arc<rtdb_unit_store::keyrings::UnitKeyrings>> {
        let lineages = rtdb_unit_store::crypt::pool_lineage::PoolLineageKms::open(
            self.domain.as_str(), scope.to_string(), Arc::clone(&self.primary), Arc::clone(&self.secondary), Arc::clone(&self.kms),
        ).await.map_err(key_home_error)?;
        Ok(Arc::new(rtdb_unit_store::keyrings::UnitKeyrings::new(lineages)))
    }

    /// The per-segment data keys `K_S` the log client seals the pool's records under, wrapped under the pool's KEK in
    /// this key home (IDEAL §0.1).
    pub(crate) async fn segment_keys(&self) -> Result<Arc<keyhome::SegmentKeys>> {
        let home = keyhome::KeyHome::open(self.domain.as_str(), Arc::clone(&self.primary), Arc::clone(&self.secondary))
            .await.map_err(key_home_error)?;
        Ok(Arc::new(keyhome::SegmentKeys::new(Arc::new(home), Arc::clone(&self.kms))))
    }
}

/// Opens the domain's `BucketKeyService` on its two key media: S3 buckets with KMS clients for each key's region, or
/// directories under one local path.
#[cfg(feature = "multi")]
pub(crate) async fn domain_key_service(settings: &crate::config::DomainStorageSettings) -> Result<rtdb_unit_store::crypt::BucketKeyService> {
    use crate::config::KeyServiceSettings;
    use rtdb_unit_store::crypt::BucketKeyService;

    match &settings.key_service {
        KeyServiceSettings::Files(path) => BucketKeyService::files(settings.domain.clone(), path.clone()).await,
        #[cfg(feature = "s3")]
        KeyServiceSettings::Buckets { primary_bucket, replica_bucket, kms_key, replica_kms_key } => {
            use rtdb_s3::key_bucket::{KmsDomainKey, S3KeyBucket};
            use rtdb_unit_store::crypt::Medium;

            async fn medium(bucket: &str, key: &crate::config::KmsKeyArn) -> Medium {
                let aws = aws_config::defaults(aws_config::BehaviorVersion::latest())
                    .region(aws_config::Region::new(key.region().to_owned())).load().await;
                Medium {
                    bucket: Arc::new(S3KeyBucket::new(aws_sdk_s3::Client::new(&aws), bucket)),
                    key: Arc::new(KmsDomainKey::new(aws_sdk_kms::Client::new(&aws), key.as_str().to_owned())),
                }
            }
            let primary = medium(primary_bucket, kms_key).await;
            let replica = medium(replica_bucket, replica_kms_key).await;
            BucketKeyService::open(settings.domain.clone(), primary, replica).await
        }
        #[cfg(not(feature = "s3"))]
        KeyServiceSettings::Buckets { .. } => Err(rtdb_value::error::Anomaly::incorrect(
            "rtdb.server/domain-storage", "domainStorage.keyService buckets require the s3 feature")),
    }
}

#[cfg(feature = "multi")]
fn key_home_error(error: keyhome::Error) -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::new(rtdb_value::error::AnomalyCategory::Unavailable, "rtdb.server/key-home",
        format!("The domain's key home does not open: {error}"))
}

/// The two buckets and the KMS of `settings`' key home.
#[cfg(feature = "multi")]
async fn domain_key_media(
    settings: &crate::config::DomainStorageSettings,
) -> Result<(Arc<dyn keyhome::KeyBucket>, Arc<dyn keyhome::KeyBucket>, Arc<dyn keyhome::Kms>)> {
    use crate::config::KeyServiceSettings;
    use keyhome::{KeyBucket, Kms};

    let (primary, secondary, kms): (Arc<dyn KeyBucket>, Arc<dyn KeyBucket>, Arc<dyn Kms>) = match &settings.key_service {
        KeyServiceSettings::Files(path) => {
            let kms = keyhome::FileKms::open(path.join("kms.key")).map_err(key_home_error)?;
            (Arc::new(keyhome::FileKeyBucket::new("primary", path.join("primary"))),
             Arc::new(keyhome::FileKeyBucket::new("secondary", path.join("secondary"))),
             Arc::new(kms))
        }
        #[cfg(feature = "s3")]
        KeyServiceSettings::Buckets { primary_bucket, replica_bucket, kms_key, replica_kms_key } => {
            use keyhome::{AwsKms, Versioning};

            struct S3KeyHomeBucket {
                name: String,
                bucket: String,
                client: aws_sdk_s3::Client,
                versioning: Versioning,
            }

            impl KeyBucket for S3KeyHomeBucket {
                fn name(&self) -> &str { &self.name }
                fn versioning(&self) -> futures::future::BoxFuture<'_, keyhome::Result<Versioning>> {
                    let v = self.versioning;
                    Box::pin(async move { Ok(v) })
                }
                fn get<'a>(&'a self, path: &'a str) -> futures::future::BoxFuture<'a, keyhome::Result<Option<(bytes::Bytes, keyhome::Tag)>>> {
                    Box::pin(async move {
                        let out = match self.client.get_object().bucket(&self.bucket).key(path).send().await {
                            Ok(out) => out,
                            Err(error)
                                if error.raw_response().map(|r| r.status().as_u16()) == Some(404)
                                    || error.as_service_error().and_then(aws_sdk_s3::error::ProvideErrorMetadata::code) == Some("NoSuchKey") =>
                            {
                                return Ok(None);
                            }
                            Err(error) => return Err(keyhome::Error::Unavailable(error.to_string())),
                        };
                        let tag = out.e_tag().map(|t| keyhome::Tag(t.to_owned()))
                            .ok_or_else(|| keyhome::Error::Unavailable(format!("{} returns no entity tag for {path}", self.name)))?;
                        let bytes = out.body.collect().await
                            .map_err(|error| keyhome::Error::Unavailable(error.to_string()))?
                            .into_bytes();
                        Ok(Some((bytes, tag)))
                    })
                }
                fn put<'a>(&'a self, path: &'a str, bytes: bytes::Bytes, condition: Option<keyhome::Precondition>) -> futures::future::BoxFuture<'a, keyhome::Result<keyhome::Tag>> {
                    Box::pin(async move {
                        let mut req = self.client.put_object().bucket(&self.bucket).key(path)
                            .body(aws_sdk_s3::primitives::ByteStream::from(bytes));
                        match condition {
                            None => {}
                            Some(keyhome::Precondition::Absent) => { req = req.if_none_match("*"); }
                            Some(keyhome::Precondition::Matches(keyhome::Tag(etag))) => { req = req.if_match(etag); }
                        }
                        match req.send().await {
                            Ok(out) => out.e_tag().map(|t| keyhome::Tag(t.to_owned()))
                                .ok_or_else(|| keyhome::Error::Unavailable(format!("{} returns no entity tag for {path}", self.name))),
                            Err(error) if matches!(error.raw_response().map(|r| r.status().as_u16()), Some(409 | 412)) => Err(keyhome::Error::Conflict),
                            Err(error) => Err(keyhome::Error::Unavailable(error.to_string())),
                        }
                    })
                }
                fn delete<'a>(&'a self, path: &'a str) -> futures::future::BoxFuture<'a, keyhome::Result<()>> {
                    Box::pin(async move {
                        match self.client.delete_object().bucket(&self.bucket).key(path).send().await {
                            Ok(_) => Ok(()),
                            Err(error) if error.raw_response().map(|r| r.status().as_u16()) == Some(404) => Ok(()),
                            Err(error) => Err(keyhome::Error::Unavailable(error.to_string())),
                        }
                    })
                }
            }

            /// The key-home bucket `bucket`, once S3 reports it has never had a versioning configuration: a deleted
            /// key must not survive as an old version (IDEAL §6), so the bucket is declared unversioned only then.
            async fn bucket(name: &str, bucket: &str, key: &crate::config::KmsKeyArn) -> Result<Arc<dyn KeyBucket>> {
                let aws = aws_config::defaults(aws_config::BehaviorVersion::latest())
                    .region(aws_config::Region::new(key.region().to_owned())).load().await;
                let client = aws_sdk_s3::Client::new(&aws);
                let versioning = client.get_bucket_versioning().bucket(bucket).send().await
                    .map_err(|error| rtdb_value::error::Anomaly::new(rtdb_value::error::AnomalyCategory::Unavailable, "rtdb.server/key-home",
                        format!("The key-home bucket {bucket}'s versioning could not be read: {error}")))?;
                require_never_versioned(bucket, &versioning)?;
                Ok(Arc::new(S3KeyHomeBucket {
                    name: name.to_owned(),
                    bucket: bucket.to_owned(),
                    client,
                    versioning: Versioning::Unversioned,
                }))
            }
            async fn kms_client(key: &crate::config::KmsKeyArn) -> aws_sdk_kms::Client {
                let aws = aws_config::defaults(aws_config::BehaviorVersion::latest())
                    .region(aws_config::Region::new(key.region().to_owned())).load().await;
                aws_sdk_kms::Client::new(&aws)
            }
            let kms = AwsKms::with_replica(kms_client(kms_key).await, kms_key.as_str().to_owned(),
                kms_client(replica_kms_key).await, replica_kms_key.as_str().to_owned(), settings.domain.as_str());
            (bucket("primary", primary_bucket, kms_key).await?,
             bucket("secondary", replica_bucket, replica_kms_key).await?,
             Arc::new(kms))
        }
        #[cfg(not(feature = "s3"))]
        KeyServiceSettings::Buckets { .. } => return Err(rtdb_value::error::Anomaly::incorrect(
            "rtdb.server/domain-storage", "domainStorage.keyService buckets require the s3 feature")),
    };
    Ok((primary, secondary, kms))
}

/// Refuses a key-home bucket with any versioning configuration, suspended included: a suspended bucket still holds
/// the versions it kept while enabled.
#[cfg(all(feature = "multi", feature = "s3"))]
fn require_never_versioned(bucket: &str, versioning: &aws_sdk_s3::operation::get_bucket_versioning::GetBucketVersioningOutput) -> Result<()> {
    if versioning.status().is_some() || versioning.mfa_delete().is_some() {
        return Err(rtdb_value::error::Anomaly::incorrect("rtdb.server/key-home-versioned",
            format!("The key-home bucket {bucket} has a versioning configuration; a key home needs a bucket that was never versioned")));
    }
    Ok(())
}

#[cfg(all(test, feature = "multi", feature = "s3"))]
mod key_home_bucket_tests {
    use aws_sdk_s3::{operation::get_bucket_versioning::GetBucketVersioningOutput, types::{BucketVersioningStatus, MfaDeleteStatus}};

    use super::require_never_versioned;

    #[test]
    fn a_key_home_bucket_that_was_ever_versioned_is_refused() {
        assert!(require_never_versioned("keys", &GetBucketVersioningOutput::builder().build()).is_ok());
        for versioning in [
            GetBucketVersioningOutput::builder().status(BucketVersioningStatus::Enabled).build(),
            GetBucketVersioningOutput::builder().status(BucketVersioningStatus::Suspended).build(),
            GetBucketVersioningOutput::builder().mfa_delete(MfaDeleteStatus::Disabled).build(),
        ] {
            assert_eq!(require_never_versioned("keys", &versioning).unwrap_err().code, "rtdb.server/key-home-versioned", "{versioning:?}");
        }
    }
}

fn disk_error(error: std::io::Error) -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::new(rtdb_value::error::AnomalyCategory::Unavailable, "rtdb.server/disk-cache", error.to_string())
}
