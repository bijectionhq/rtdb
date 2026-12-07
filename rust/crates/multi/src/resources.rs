use std::sync::Arc;
use rtdb_budget::memory::MemoryBudget;
use rtdb_metrics::Registry;
use rtdb_value::error::Result;
use rtdb_unit_store::disk_cache::DiskCache;

use crate::config::NodeConfiguration;

/// Opens the disk cache `config` names, with its metric registration; the caller closes the cache once its readers join.
pub(crate) fn open_disk_cache(
    config: &NodeConfiguration, memory: &Arc<MemoryBudget>, metrics: &Arc<Registry>, clock: &'static dyn rtdb_budget::runtime::HostClock,
) -> Result<(Option<Arc<DiskCache>>, Vec<rtdb_metrics::MetricRegistration>)> {
    let Some(settings) = &config.disk_cache else { return Ok((None, Vec::new())) };
    std::fs::create_dir_all(&settings.path).map_err(disk_error)?;
    let capacity = match settings.maximum_bytes {
        Some(bytes) => bytes,
        None => (fs2::total_space(&settings.path).map_err(disk_error)? as f64 * settings.maximum_ratio) as u64,
    };
    let cache = DiskCache::open(&settings.path, capacity, Arc::clone(memory), clock)?;
    let registration = crate::cache_metrics::register_disk_cache(metrics, Arc::clone(&cache))?;
    Ok((Some(cache), vec![registration]))
}

/// The external source kinds a Multi node runs, by binding kind, each dereferencing a binding's credential through
/// `credentials`, its storage domain's key home.
#[cfg(feature = "multi")]
pub fn source_factories(credentials: &Arc<dyn rtdb_unit_store::crypt::source_credentials::SourceCredentials>, memory: &Arc<MemoryBudget>, clock: &'static dyn rtdb_budget::runtime::HostClock) -> rtdb_tx::external_source::SourceFactories {
    #[cfg(not(feature = "kafka-connect"))]
    let _ = clock;
    #[allow(unused_mut)]
    let mut sources = rtdb_tx::external_source::SourceFactories::new();
    #[cfg(feature = "pg-source")]
    {
        let factory = rtdb_pg_source::PostgresSourceFactory::new(Arc::clone(credentials), Arc::clone(memory));
        sources.insert("xtdb.postgres.proto.PostgresSourceConfig".into(), Arc::new(factory));
    }
    #[cfg(feature = "kafka-connect")]
    {
        use rtdb_kafka::connect_transport;
        use rtdb_kafka_connect::transport::BrokerTransport;

        let broker = BrokerTransport {
            source_properties: connect_transport::source_properties,
            consumer: rtdb_kafka::client::prepare,
            resolve_producer: connect_transport::resolve_producer,
            translate_producer: connect_transport::translate_producer,
            producer: connect_transport::prepare_producer,
            parse_jaas: rtdb_kafka::config::parse_jaas,
            registry_http: connect_transport::registry_http,
        };
        let now_millis = rtdb_auth::Clock::now(&clock).0.div_euclid(1000);
        let environment = rtdb_kafka_connect::DateEnvironmentInput {
            language: "en".into(),
            script: String::new(),
            region: "US".into(),
            variant: String::new(),
            unicode: std::collections::BTreeMap::new(),
            timezone: "UTC".into(),
            initialized_at: now_millis,
            observed_at: now_millis,
            constructed_at: now_millis,
        };
        let factory = rtdb_kafka_connect::KafkaConnectSourceFactory::new(
            Arc::clone(credentials), Arc::clone(memory), environment, broker,
        );
        sources.insert("xtdb.kafka.connectsrc.proto.KafkaConnectSourceConfig".into(), Arc::new(factory));
    }
    #[cfg(not(any(feature = "pg-source", feature = "kafka-connect")))]
    let _ = (credentials, memory);
    sources
}

/// The source credentials kept in the key home of `settings`' storage domain.
#[cfg(feature = "multi")]
pub async fn domain_source_credentials(settings: &crate::config::DomainStorageSettings) -> Result<rtdb_unit_store::crypt::source_credentials::KeyHomeSourceCredentials> {
    let (primary, secondary, kms) = domain_key_media(settings).await?;
    rtdb_unit_store::crypt::source_credentials::KeyHomeSourceCredentials::new(settings.domain.as_str(), primary, secondary, kms)
}

#[cfg(feature = "hosted")]
pub(crate) async fn domain_due_signing_keys(
    settings: &crate::config::DomainStorageSettings, cell: &str, pool: &str,
) -> Result<rtdb_unit_store::crypt::due_signing::DueSigningKeys> {
    let (primary, replica, kms) = domain_key_media(settings).await?;
    rtdb_unit_store::crypt::due_signing::DueSigningKeys::new(settings.domain.as_str(), cell, pool, primary, replica, kms)
        .map_err(key_home_error)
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
            use rtdb_unit_store::crypt::{Medium, bucket::aws::{KmsDomainKey, S3KeyBucket}};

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

/// Opens the key home the domain's publication keyrings live in, on the same two media as its key service: S3 buckets
/// under the domain's KMS key, or directories under one local path keyed by a local file.
#[cfg(feature = "multi")]
pub(crate) async fn domain_keyrings(
    settings: &crate::config::DomainStorageSettings, scope: &rtdb_identity::Scope,
) -> Result<Arc<rtdb_unit_store::keyrings::UnitKeyrings>> {
    let (primary, replica, kms) = domain_key_media(settings).await?;
    let lineages = rtdb_unit_store::crypt::pool_lineage::PoolLineageKms::open(
        settings.domain.as_str(), scope.to_string(), primary, replica, kms,
    ).await.map_err(key_home_error)?;
    Ok(Arc::new(rtdb_unit_store::keyrings::UnitKeyrings::new(lineages)))
}

#[cfg(feature = "multi")]
/// The per-segment data keys `K_S` the log client seals the pool's records under, wrapped under the pool's KEK in the
/// domain's key home (IDEAL §0.1).
pub async fn domain_segment_keys(settings: &crate::config::DomainStorageSettings) -> Result<Arc<keyhome::SegmentKeys>> {
    let (home, kms) = domain_key_home(settings).await?;
    Ok(Arc::new(keyhome::SegmentKeys::new(home, kms)))
}

#[cfg(feature = "multi")]
fn key_home_error(error: keyhome::Error) -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::new(rtdb_value::error::AnomalyCategory::Unavailable, "rtdb.server/key-home",
        format!("The domain's key home does not open: {error}"))
}

#[cfg(feature = "multi")]
async fn domain_key_home(
    settings: &crate::config::DomainStorageSettings,
) -> Result<(Arc<keyhome::KeyHome>, Arc<dyn keyhome::Kms>)> {
    let (primary, secondary, kms) = domain_key_media(settings).await?;
    let home = keyhome::KeyHome::open(settings.domain.as_str(), primary, secondary).await.map_err(key_home_error)?;
    Ok((Arc::new(home), kms))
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
            use keyhome::{AwsKms, ObjectStoreBucket, Versioning};

            /// The key-home bucket `bucket`, once S3 reports it has never had a versioning configuration: a deleted
            /// key must not survive as an old version (IDEAL §6), so the bucket is declared unversioned only then.
            async fn bucket(name: &str, bucket: &str, key: &crate::config::KmsKeyArn) -> Result<Arc<dyn KeyBucket>> {
                let aws = aws_config::defaults(aws_config::BehaviorVersion::latest())
                    .region(aws_config::Region::new(key.region().to_owned())).load().await;
                let versioning = aws_sdk_s3::Client::new(&aws).get_bucket_versioning().bucket(bucket).send().await
                    .map_err(|error| rtdb_value::error::Anomaly::new(rtdb_value::error::AnomalyCategory::Unavailable, "rtdb.server/key-home",
                        format!("The key-home bucket {bucket}'s versioning could not be read: {error}")))?;
                require_never_versioned(bucket, &versioning)?;
                let client = object_store::aws::AmazonS3Builder::from_env()
                    .with_bucket_name(bucket)
                    .with_region(key.region())
                    .build()
                    .map_err(|error| rtdb_value::error::Anomaly::incorrect("rtdb.server/key-home",
                        format!("The key-home bucket {bucket} does not open: {error}")))?;
                Ok(Arc::new(ObjectStoreBucket::new(name, Arc::new(client), Versioning::Unversioned)))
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
