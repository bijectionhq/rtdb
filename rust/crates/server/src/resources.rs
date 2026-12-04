use std::sync::Arc;
use rtdb_columnar::MemoryBudget;
use rtdb_crypt::KeyService;
use rtdb_metrics::Registry;
use rtdb_node::{ExternalSources, NativeResources};
use rtdb_types::Result;
use rtdb_storage::disk_cache::DiskCache;

use crate::config::{NodeConfiguration, RemoteConfig};

/// Constructs backend factories without opening a node or starting any driver.
/// - Inputs: validated node configuration, shared allocation budget, and metric registry.
/// - Ownership: returned factories own their configuration and memory-budget references.
///   Retain returned metric registrations while their samples are required.
///   Close the resource factory after its consumers and drivers join, including failed startup.
/// - Errors: credential resolution and local disk-cache initialization can fail with a provider or configuration anomaly.
pub fn open_backend_resources(config: &NodeConfiguration, memory: &Arc<MemoryBudget>, metrics: &Arc<Registry>) -> Result<(NativeResources, ExternalSources, Vec<rtdb_metrics::MetricRegistration>)> {
    open_backend_resources_with_keys(config, memory, metrics, None)
}

/// As [`open_backend_resources`], with `keys` holding token keys and, where `RTDB_V1_CHECKPOINT_KEY_VAULT` is set, the
/// default database's checkpoint generation; [`open_domain_key_service`] opens it from `domainStorage`.
pub fn open_backend_resources_with_keys(
    config: &NodeConfiguration, memory: &Arc<MemoryBudget>, metrics: &Arc<Registry>, keys: Option<Arc<dyn KeyService>>,
) -> Result<(NativeResources, ExternalSources, Vec<rtdb_metrics::MetricRegistration>)> {
    let mut resources = NativeResources::default()
        .with_apple_sync(config.apple_sync)
        .with_local_log_clock(Arc::new(rtdb_node::SystemClock), config.local_log_uses_clock);
    let classic_vault = config.key_vaults.classic.as_deref()
        .map(|path| rtdb_storage::sealing::ClassicKeyVault::open(path).map(|vault| vault.with_apple_sync(config.apple_sync)))
        .transpose()?;
    if let Some(vault) = &classic_vault {
        resources = resources.with_classic_key_vault(vault.clone());
    }
    if let Some(keys) = &keys {
        resources = resources.with_key_service(Arc::clone(keys));
    }
    let local_erasure = config.default_v1_serving && config.default_erasure.local;
    let kafka_erasure = config.default_erasure.kafka;
    let checkpoint_vault = config.key_vaults.v1_checkpoint.as_deref();
    if kafka_erasure && (!cfg!(feature = "kafka") || !config.default_v1_serving || classic_vault.is_none() || checkpoint_vault.is_none()) {
        return Err(rtdb_types::Anomaly::incorrect("rtdb.server/kafka-erasure",
            "defaultKafkaErasure requires native Kafka, defaultV1Serving, the classic key vault and the checkpoint directory"));
    }
    if let Some(path) = checkpoint_vault {
        let keys = keys.ok_or_else(|| rtdb_types::Anomaly::incorrect("rtdb.server/key-vault",
            "Checkpoint generations live in the domainStorage key service, which this node does not configure"))?;
        if let Some(classic) = &classic_vault {
            classic.require_separate_path(path)?;
        }
        resources = if local_erasure || kafka_erasure {
            resources.with_default_erasure_checkpoint_keys(keys, path.to_owned(), local_erasure, kafka_erasure)
        } else {
            resources.with_native_checkpoint_keys(keys)
        };
    }
    let sources = ExternalSources::new();
    let mut registrations = Vec::new();
    if let Some(settings) = &config.disk_cache {
        std::fs::create_dir_all(&settings.path).map_err(disk_error)?;
        if let Some(vault) = &classic_vault {
            vault.require_separate_path(&settings.path)?;
        }
        let capacity = match settings.maximum_bytes {
            Some(bytes) => bytes,
            None => (fs2::total_space(&settings.path).map_err(disk_error)? as f64 * settings.maximum_ratio) as u64,
        };
        let cache = DiskCache::open(&settings.path, capacity, Arc::clone(memory))?;
        registrations.push(rtdb_storage::cache_metrics::register_disk_cache(&metrics, Arc::clone(&cache))?);
        resources = resources.with_disk_cache(cache);
    }
    #[cfg(feature = "kafka")]
    {
        let clusters = config.remotes.iter().filter_map(|(name, remote)| match remote {
            RemoteConfig::Kafka { bootstrap_servers, properties, properties_file, schema_registry_url } => Some((name.clone(), rtdb_kafka::KafkaClusterConfig {
                bootstrap_servers: bootstrap_servers.clone(), properties_map: properties.iter().map(|(name, secret)| (name.clone(), secret.expose().to_owned())).collect(),
                properties_file: properties_file.clone(), schema_registry_url: schema_registry_url.clone(),
            })),
            _ => None,
        }).collect::<std::collections::BTreeMap<_, _>>();
        let (warnings, publication) = rtdb_kafka::KafkaWarningMetrics::publish(metrics)?;
        registrations.push(publication);
        resources = resources.with_kafka_topic_creation(clusters, warnings, config.kafka_auto_create_topic, Arc::clone(memory))?;
    }
    #[cfg(feature = "s3")]
    {
        let remotes = config.remotes.iter().filter_map(|(name, remote)| match remote {
            RemoteConfig::S3 { access_key, secret_key } => Some((name.clone(), rtdb_s3::S3Credentials { access_key: access_key.expose().into(), secret_key: secret_key.expose().into() })),
            _ => None,
        }).collect::<std::collections::BTreeMap<_, _>>();
        resources = resources.with_s3(Arc::new(remotes))?;
    }
    #[cfg(feature = "azure")]
    {
        let remotes = config.remotes.iter().filter_map(|(name, remote)| match remote {
            RemoteConfig::Azure { connection_string, storage_account_key } => Some((name.clone(), rtdb_azure::AzureCredentials {
                connection_string: connection_string.as_ref().map(|secret| secret.expose().into()), storage_account_key: storage_account_key.as_ref().map(|secret| secret.expose().into()),
            })),
            _ => None,
        }).collect::<std::collections::BTreeMap<_, _>>();
        resources = resources.with_azure(Arc::new(remotes))?;
    }
    #[cfg(feature = "gcs")]
    { resources = resources.with_gcs()?; }
    Ok((resources, sources, registrations))
}

pub(crate) use open_backend_resources_with_keys as open;

/// The external source kinds a Multi node runs, by binding kind, with the connection settings and credentials of the
/// node's configured remotes.
#[cfg(feature = "multi")]
pub fn source_factories(config: &NodeConfiguration, memory: &Arc<MemoryBudget>) -> Result<rtdb_db::SourceFactories> {
    #[allow(unused_mut)]
    let mut sources = rtdb_db::SourceFactories::new();
    #[cfg(feature = "pg-source")]
    {
        use rtdb_node::{PostgresSourceFactory, PostgresSourceRemote};

        let remotes = config.remotes.iter().map(|(name, remote)| {
            let entry = match remote {
                RemoteConfig::Postgres { hostname, port, database, username, password } => {
                    let mut remote = rtdb_pg_source::Remote::new(hostname.clone(), database.clone(), username.clone(), password.expose().into());
                    remote.port = *port;
                    PostgresSourceRemote::Postgres(remote)
                }
                RemoteConfig::Kafka { .. } => PostgresSourceRemote::Other("KafkaCluster"),
                RemoteConfig::S3 { .. } => PostgresSourceRemote::Other("S3Remote"),
                RemoteConfig::Azure { .. } => PostgresSourceRemote::Other("AzureRemote"),
            };
            (name.clone(), entry)
        }).collect();
        let factory = PostgresSourceFactory::from_remote_registry(remotes, Arc::clone(memory))?;
        sources.insert("xtdb.postgres.proto.PostgresSourceConfig".into(), Arc::new(factory));
    }
    #[cfg(feature = "kafka-connect")]
    {
        let clusters = config.remotes.iter().filter_map(|(name, remote)| match remote {
            RemoteConfig::Kafka { bootstrap_servers, properties, properties_file, schema_registry_url } => Some((name.clone(), rtdb_kafka::KafkaClusterConfig {
                bootstrap_servers: bootstrap_servers.clone(), properties_map: properties.iter().map(|(name, secret)| (name.clone(), secret.expose().to_owned())).collect(),
                properties_file: properties_file.clone(), schema_registry_url: schema_registry_url.clone(),
            })),
            _ => None,
        }).collect();
        let factory = rtdb_node::KafkaConnectSourceFactory::new(clusters, Arc::clone(memory), Arc::new(rtdb_node::SystemClock));
        sources.insert("xtdb.kafka.connectsrc.proto.KafkaConnectSourceConfig".into(), Arc::new(factory));
    }
    #[cfg(not(any(feature = "pg-source", feature = "kafka-connect")))]
    let _ = (config, memory);
    Ok(sources)
}

/// The key service of `config`'s storage domain, or `None` when it names none.
#[cfg(feature = "multi")]
pub async fn open_domain_key_service(config: &NodeConfiguration) -> Result<Option<Arc<dyn KeyService>>> {
    match &config.domain_storage {
        None => Ok(None),
        Some(settings) => {
            let keys: Arc<dyn KeyService> = Arc::new(domain_key_service(settings).await?);
            Ok(Some(keys))
        }
    }
}

/// The key service of `config`'s storage domain: always `None`, since only a Multi build reads `domainStorage`.
#[cfg(not(feature = "multi"))]
pub async fn open_domain_key_service(_config: &NodeConfiguration) -> Result<Option<Arc<dyn KeyService>>> { Ok(None) }

/// Opens the domain's `BucketKeyService` on its two key media: S3 buckets with KMS clients for each key's region, or
/// directories under one local path.
#[cfg(feature = "multi")]
pub(crate) async fn domain_key_service(settings: &crate::config::DomainStorageSettings) -> Result<rtdb_crypt::BucketKeyService> {
    use crate::config::KeyServiceSettings;
    use rtdb_crypt::BucketKeyService;

    match &settings.key_service {
        KeyServiceSettings::Files(path) => BucketKeyService::files(settings.domain.clone(), path.clone()).await,
        #[cfg(feature = "s3")]
        KeyServiceSettings::Buckets { primary_bucket, replica_bucket, kms_key, replica_kms_key } => {
            use rtdb_crypt::{Medium, bucket::aws::{KmsDomainKey, S3KeyBucket}};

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
        KeyServiceSettings::Buckets { .. } => Err(rtdb_types::Anomaly::incorrect(
            "rtdb.server/domain-storage", "domainStorage.keyService buckets require the s3 feature")),
    }
}

/// Opens the key home the domain's publication keyrings live in, on the same two media as its key service: S3 buckets
/// under the domain's KMS key, or directories under one local path keyed by a local file.
#[cfg(feature = "multi")]
pub(crate) async fn domain_keyrings(
    settings: &crate::config::DomainStorageSettings,
) -> Result<Arc<rtdb_storage::sealing::keyrings::UnitKeyrings>> {
    let (home, kms) = domain_key_home(settings).await?;
    Ok(Arc::new(rtdb_storage::sealing::keyrings::UnitKeyrings::new(Arc::new(keyhome::LineageSecrets::new(home, kms)))))
}

#[cfg(feature = "multi")]
/// The per-segment data keys `K_S` the log client seals the pool's records under, wrapped under the pool's KEK in the
/// domain's key home (IDEAL §0.1).
pub async fn domain_segment_keys(settings: &crate::config::DomainStorageSettings) -> Result<Arc<keyhome::SegmentKeys>> {
    let (home, kms) = domain_key_home(settings).await?;
    Ok(Arc::new(keyhome::SegmentKeys::new(home, kms)))
}

#[cfg(feature = "multi")]
async fn domain_key_home(
    settings: &crate::config::DomainStorageSettings,
) -> Result<(Arc<keyhome::KeyHome>, Arc<dyn keyhome::Kms>)> {
    use crate::config::KeyServiceSettings;
    use keyhome::{KeyBucket, KeyHome, Kms};

    fn key_home_error(error: keyhome::Error) -> rtdb_types::Anomaly {
        rtdb_types::Anomaly::new(rtdb_types::AnomalyCategory::Unavailable, "rtdb.server/key-home",
            format!("The domain's key home does not open: {error}"))
    }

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
                    .map_err(|error| rtdb_types::Anomaly::new(rtdb_types::AnomalyCategory::Unavailable, "rtdb.server/key-home",
                        format!("The key-home bucket {bucket}'s versioning could not be read: {error}")))?;
                require_never_versioned(bucket, &versioning)?;
                let client = object_store::aws::AmazonS3Builder::from_env()
                    .with_bucket_name(bucket)
                    .with_region(key.region())
                    .build()
                    .map_err(|error| rtdb_types::Anomaly::incorrect("rtdb.server/key-home",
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
        KeyServiceSettings::Buckets { .. } => return Err(rtdb_types::Anomaly::incorrect(
            "rtdb.server/domain-storage", "domainStorage.keyService buckets require the s3 feature")),
    };
    let home = KeyHome::open(settings.domain.as_str(), primary, secondary).await.map_err(key_home_error)?;
    Ok((Arc::new(home), kms))
}

/// Refuses a key-home bucket with any versioning configuration, suspended included: a suspended bucket still holds
/// the versions it kept while enabled.
#[cfg(all(feature = "multi", feature = "s3"))]
fn require_never_versioned(bucket: &str, versioning: &aws_sdk_s3::operation::get_bucket_versioning::GetBucketVersioningOutput) -> Result<()> {
    if versioning.status().is_some() || versioning.mfa_delete().is_some() {
        return Err(rtdb_types::Anomaly::incorrect("rtdb.server/key-home-versioned",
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

fn disk_error(error: std::io::Error) -> rtdb_types::Anomaly {
    rtdb_types::Anomaly::new(rtdb_types::AnomalyCategory::Unavailable, "rtdb.server/disk-cache", error.to_string())
}

/// The key home the native node's databases derive their lineage secrets from, with the store their birth records are
/// kept in: the domain's key home and a `native` store beside its data where `domainStorage` is configured, else a key
/// home under the classic key vault, else, for a playground node only, a key home that dies with the process.
/// `None` leaves every native database refusing `rtdb/lineage-secrets-unconfigured` when it opens.
#[cfg(feature = "multi")]
pub(crate) async fn native_key_home(config: &NodeConfiguration) -> Result<Option<rtdb_db::KeyHomeLineageSecrets>> {
    use keyhome::{FileKeyBucket, FileKms, Key32, KeyBucket, KeyHome, LineageSecrets, MemoryKeyBucket, MemoryKms};
    use rtdb_storage::{LocalStore, MemoryStore, ObjectStore};

    use crate::config::DomainObjects;

    fn key_home_error(error: keyhome::Error) -> rtdb_types::Anomaly {
        rtdb_types::Anomaly::new(rtdb_types::AnomalyCategory::Unavailable, "rtdb.server/key-home",
            format!("The native node's key home does not open: {error}"))
    }

    if let Some(settings) = &config.domain_storage {
        let keyrings = domain_keyrings(settings).await?;
        let store: Arc<dyn ObjectStore> = match &settings.objects {
            DomainObjects::Files(path) => Arc::new(LocalStore::open(path.join("native"))?),
            #[cfg(feature = "s3")]
            DomainObjects::S3 { bucket, prefix } => {
                let aws = aws_config::defaults(aws_config::BehaviorVersion::latest()).load().await;
                let mut objects = rtdb_s3::S3Config::new(bucket.clone());
                objects.prefix = prefix.clone();
                objects.region = aws.region().map(|region| region.as_ref().to_owned());
                let root = rtdb_storage::ObjectKey::new(format!("data/{}/native", settings.domain))?;
                objects.open(&root, &std::collections::BTreeMap::<String, rtdb_s3::S3Credentials>::new(), rtdb_storage::IoRegion::new()).await?
            }
            #[cfg(not(feature = "s3"))]
            DomainObjects::S3 { .. } => return Err(rtdb_types::Anomaly::incorrect(
                "rtdb.server/domain-storage", "domainStorage.bucket requires the s3 feature")),
        };
        return Ok(Some(rtdb_db::KeyHomeLineageSecrets::new(store, Arc::clone(keyrings.lineages()))));
    }
    let (primary, secondary, kms, store): (Arc<dyn KeyBucket>, Arc<dyn KeyBucket>, Arc<dyn keyhome::Kms>, Arc<dyn ObjectStore>) =
        match &config.key_vaults.classic {
            Some(vault) => {
                let path = vault.join("keyhome");
                std::fs::create_dir_all(&path).map_err(disk_error)?;
                (Arc::new(FileKeyBucket::new("primary", path.join("primary"))),
                 Arc::new(FileKeyBucket::new("secondary", path.join("secondary"))),
                 Arc::new(FileKms::open(path.join("kms.key")).map_err(key_home_error)?),
                 Arc::new(LocalStore::open(path.join("families"))?))
            }
            None if config.playground => (
                Arc::new(MemoryKeyBucket::new("primary")), Arc::new(MemoryKeyBucket::new("secondary")),
                Arc::new(MemoryKms::new(Key32::random().map_err(key_home_error)?)), Arc::new(MemoryStore::default()),
            ),
            None => return Ok(None),
        };
    let home = KeyHome::open("native", primary, secondary).await.map_err(key_home_error)?;
    Ok(Some(rtdb_db::KeyHomeLineageSecrets::new(store, Arc::new(LineageSecrets::new(Arc::new(home), kms)))))
}

#[cfg(all(test, feature = "multi"))]
mod native_key_home_tests {
    use rtdb_node::ResourceFactory;

    use super::*;

    async fn secret(config: &NodeConfiguration, database: [u8; 16]) -> Result<[u8; 32]> {
        let families = native_key_home(config).await?.expect("a key home");
        let resources = NativeResources::default().with_key_home(families);
        resources.lineage_secrets()?.of(database).lineage_secret().await
    }

    #[tokio::test]
    async fn a_native_database_founds_its_family_in_the_classic_vaults_key_home_and_keeps_its_secret_across_opens() {
        let vault = tempfile::tempdir().unwrap();
        let mut config = NodeConfiguration::from_yaml("").unwrap();
        config.key_vaults.classic = Some(vault.path().to_owned());
        let first = secret(&config, [1; 16]).await.unwrap();
        assert_eq!(secret(&config, [1; 16]).await.unwrap(), first, "a reopened node derives the same iids");
        assert_ne!(secret(&config, [2; 16]).await.unwrap(), first, "each native database founds its own family");
    }

    #[tokio::test]
    async fn only_a_playground_node_runs_without_a_durable_key_home() {
        let mut config = NodeConfiguration::from_yaml("").unwrap();
        assert!(native_key_home(&config).await.unwrap().is_none());
        config.playground = true;
        secret(&config, [1; 16]).await.unwrap();
    }
}
