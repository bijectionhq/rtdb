use std::{env, fs, net::Ipv4Addr, num::NonZeroUsize, sync::Arc};

use aws_sdk_s3::{
    Client,
    types::{
        AbortIncompleteMultipartUpload, BucketLifecycleConfiguration, BucketLocationConstraint,
        BucketVersioningStatus, CreateBucketConfiguration, ExpirationStatus, LifecycleRule,
        LifecycleRuleFilter, ObjectLockEnabled,
    },
};
use bytes::Bytes;
use logkeeper_net::S3Objects;
use rtdb_blob::{
    BlobRetirement, BlobStore, CreateOutcome, EraseOutcome, IoRegion, NamespaceId, ObjectKey,
    ReadContext, ReplaceOutcome, VersionEntry, VersionInventory, contract, error::Error,
};
use rtdb_budget::memory::MemoryBudget;
use rtdb_net::TcpNetwork;
use rtdb_outbound::{
    AwsHttpClient, HttpClient, Infrastructure, InfrastructureEndpoint, NonZeroTimeout, TrustAnchors,
};
use rtdb_value::position::ObjectNamespace;
use url::{Host, Url};

use super::{S3BlobStore, build_sdk_client, describe_sdk_error, open_probed, validate_endpoint};
use crate::{
    S3Config,
    credential_port::{S3Credential, S3CredentialPort},
};

struct MinioCredentials(S3Credential);

#[async_trait::async_trait]
impl S3CredentialPort for MinioCredentials {
    async fn credential(&self) -> rtdb_value::error::Result<S3Credential> {
        Ok(self.0.clone())
    }
}

fn required_env(name: &str) -> String {
    env::var(name).unwrap_or_else(|_| panic!("set {name} to a UTF-8 value for the MinIO test"))
}

struct MinioBucket {
    config: S3Config,
    endpoint: Url,
    http: AwsHttpClient,
    credentials: Arc<dyn S3CredentialPort>,
    client: Client,
}

async fn create_minio_bucket() -> MinioBucket {
    let region = required_env("RTDB_MINIO_REGION");
    let mut config = S3Config::new(required_env("RTDB_MINIO_BUCKET"));
    config.region = Some(region.clone());
    config.endpoint = Some(required_env("RTDB_MINIO_ENDPOINT"));
    let endpoint = validate_endpoint(config.endpoint.as_deref())
        .expect("valid MinIO HTTPS endpoint")
        .expect("configured MinIO HTTPS endpoint");
    assert_eq!(
        endpoint.host(),
        Some(Host::Ipv4(Ipv4Addr::LOCALHOST)),
        "RTDB_MINIO_ENDPOINT must use 127.0.0.1"
    );
    assert_eq!(
        endpoint.path(),
        "/",
        "RTDB_MINIO_ENDPOINT must be an origin"
    );
    let ca = fs::read(required_env("RTDB_MINIO_CA_CERT")).expect("read MinIO CA PEM");
    let anchors = TrustAnchors::from_pem(&ca).expect("parse MinIO CA PEM");
    let origin =
        InfrastructureEndpoint::new(endpoint.as_str(), Some(anchors)).expect("pin MinIO origin");
    let network = Arc::new(TcpNetwork::new(rtdb_effects::system::monotonic()));
    let grant = Infrastructure::new(network, vec![origin], None).expect("grant MinIO HTTPS");
    let http = AwsHttpClient::new(
        HttpClient::new(grant, MemoryBudget::new(1 << 20)),
        NonZeroTimeout::from_secs(5).unwrap(),
        NonZeroUsize::new(1 << 20).unwrap(),
    );
    let credentials: Arc<dyn S3CredentialPort> = Arc::new(MinioCredentials(S3Credential {
        access_key_id: required_env("RTDB_MINIO_ACCESS_KEY"),
        secret_access_key: required_env("RTDB_MINIO_SECRET_KEY"),
        session_token: None,
        expires_at: None,
    }));
    let client = build_sdk_client(
        &config,
        http.clone(),
        &region,
        Some(&endpoint),
        Arc::clone(&credentials),
    );

    // Creating a bucket with object lock also enables versioning.
    let mut create = client
        .create_bucket()
        .bucket(&config.bucket)
        .object_lock_enabled_for_bucket(true);
    if region != "us-east-1" {
        create = create.create_bucket_configuration(
            CreateBucketConfiguration::builder()
                .location_constraint(BucketLocationConstraint::from(region.as_str()))
                .build(),
        );
    }
    create
        .send()
        .await
        .unwrap_or_else(|error| panic!("CreateBucket failed: {}", describe_sdk_error(&error)));

    MinioBucket {
        config,
        endpoint,
        http,
        credentials,
        client,
    }
}

/// MinIO does not support the `AbortIncompleteMultipartUpload` lifecycle action required at open.
#[tokio::test]
#[ignore = "requires a disposable local MinIO with TLS. Run dev/s3-contract-minio.sh"]
async fn blob_store_contract_over_minio() {
    let MinioBucket {
        config,
        http,
        credentials,
        client,
        ..
    } = create_minio_bucket().await;

    let lifecycle = BucketLifecycleConfiguration::builder()
        .rules(
            LifecycleRule::builder()
                .id("abort-incomplete-multipart")
                .filter(LifecycleRuleFilter::builder().prefix("").build())
                .status(ExpirationStatus::Enabled)
                .abort_incomplete_multipart_upload(
                    AbortIncompleteMultipartUpload::builder()
                        .days_after_initiation(1)
                        .build(),
                )
                .build()
                .unwrap(),
        )
        .build()
        .unwrap();
    let lifecycle_setup = client
        .put_bucket_lifecycle_configuration()
        .bucket(&config.bucket)
        .lifecycle_configuration(lifecycle)
        .send()
        .await
        .map_err(|error| describe_sdk_error(&error));
    if let Err(error) = &lifecycle_setup {
        eprintln!("PutBucketLifecycleConfiguration failed: {error}");
    }

    let Err(error) = open_probed(&config, http, credentials, IoRegion::new(rtdb_effects::system::monotonic())).await else {
        panic!("RTDB S3 open unexpectedly accepted the MinIO bucket");
    };
    let Error::ProbeRefused { provider, reason } = error else {
        panic!("RTDB S3 open returned an unexpected error: {error}");
    };
    assert_eq!(provider, "s3");
    assert!(
        reason.contains("AbortIncompleteMultipartUpload"),
        "{reason}"
    );
    eprintln!("RTDB S3 open refused MinIO as expected: {reason}");
}

async fn versioned_minio_store() -> S3BlobStore {
    let MinioBucket {
        config,
        endpoint,
        client,
        ..
    } = create_minio_bucket().await;

    let head = client
        .head_bucket()
        .bucket(&config.bucket)
        .send()
        .await
        .unwrap_or_else(|error| panic!("HeadBucket failed: {}", describe_sdk_error(&error)));
    let configured_region = config.region.as_deref().unwrap();
    let region = head
        .bucket_region()
        .filter(|region| !region.is_empty())
        .unwrap_or(configured_region);
    assert_eq!(region, configured_region);
    eprintln!("HeadBucket passed with region {region}");

    let versioning = client
        .get_bucket_versioning()
        .bucket(&config.bucket)
        .send()
        .await
        .unwrap_or_else(|error| {
            panic!("GetBucketVersioning failed: {}", describe_sdk_error(&error))
        });
    assert_eq!(versioning.status(), Some(&BucketVersioningStatus::Enabled));
    eprintln!("GetBucketVersioning passed with versioning enabled");

    let object_lock = client
        .get_object_lock_configuration()
        .bucket(&config.bucket)
        .send()
        .await
        .unwrap_or_else(|error| {
            panic!(
                "GetObjectLockConfiguration failed: {}",
                describe_sdk_error(&error)
            )
        });
    assert_eq!(
        object_lock
            .object_lock_configuration()
            .and_then(|configuration| configuration.object_lock_enabled()),
        Some(&ObjectLockEnabled::Enabled)
    );
    eprintln!("GetObjectLockConfiguration passed with object lock enabled");

    let bucket = config.bucket;
    S3BlobStore {
        client,
        prefix: None,
        namespace: NamespaceId::from_probe(format!("s3:{endpoint}:{region}:{bucket}")),
        s3_namespace: ObjectNamespace {
            bucket: bucket.clone(),
            endpoint: Some(endpoint.to_string()),
            region: Some(region.to_owned()),
        },
        bucket,
        io: IoRegion::new(rtdb_effects::system::monotonic()),
    }
}

/// Runs the BlobStore contract while skipping probe 4, the multipart-abort lifecycle check.
/// Production `open` still refuses a MinIO bucket without the required lifecycle action.
#[tokio::test]
#[ignore = "requires a disposable local MinIO with TLS. Run dev/s3-contract-minio.sh"]
async fn blob_store_operations_over_minio_without_the_lifecycle_probe() {
    let store = versioned_minio_store().await;
    contract::exercise(&store, "blob-contract").await;
}

async fn seed_version_history(store: &S3BlobStore) -> Vec<VersionEntry> {
    let prefix = ObjectKey::new("dir").unwrap();
    let key = ObjectKey::new("dir/item").unwrap();
    let sibling = ObjectKey::new("dir/item-neighbor").unwrap();
    let CreateOutcome::Created(tag) = store.create(&key, Bytes::from_static(b"old")).await.unwrap() else {
        panic!("expected a new key");
    };
    assert!(matches!(
        store.replace(&key, &tag, Bytes::from_static(b"updated")).await.unwrap(),
        ReplaceOutcome::Replaced(_)
    ));
    let marker = store.client.delete_object().bucket(&store.bucket).key(key.as_str()).send().await.unwrap();
    let body = Bytes::from_static(b"keep");
    assert!(matches!(store.create(&sibling, body).await.unwrap(), CreateOutcome::Created(_)));

    let page = store.list_versions(Some(&prefix), None, 10).await.unwrap();
    assert!(page.next.is_none());
    let mut entries = page.entries;
    entries.sort_by_key(|entry| (entry.key != key, !entry.is_delete_marker, entry.size));
    assert_eq!(entries.len(), 4);
    let observed: Vec<_> = entries.iter()
        .map(|entry| (&entry.key, entry.size, entry.is_latest, entry.is_delete_marker))
        .collect();
    assert_eq!(observed, [
        (&key, 0, true, true),
        (&key, 3, false, false),
        (&key, 7, false, false),
        (&sibling, 4, true, false),
    ]);
    assert_eq!(entries[0].version.version, marker.version_id().unwrap());
    assert_ne!(entries[1].version, entries[2].version);
    entries
}

#[tokio::test]
#[ignore = "requires a disposable local MinIO with TLS. Run dev/s3-contract-minio.sh"]
async fn version_pagination_over_minio() {
    let store = versioned_minio_store().await;
    let expected = seed_version_history(&store).await;
    let prefix = ObjectKey::new("dir").unwrap();
    let mut entries = Vec::new();
    let mut next = None;
    for _ in 0..5 {
        let page = store.list_versions(Some(&prefix), next.as_ref(), 1).await.unwrap();
        assert!(page.entries.len() <= 1);
        entries.extend(page.entries);
        next = page.next;
        if next.is_none() {
            break;
        }
    }
    assert!(next.is_none());
    assert_eq!(entries.len(), expected.len());
    for version in expected {
        assert!(entries.contains(&version));
    }
}

#[tokio::test]
#[ignore = "requires a disposable local MinIO with TLS. Run dev/s3-contract-minio.sh"]
async fn exact_version_erasure_over_minio() {
    let store = versioned_minio_store().await;
    let entries = seed_version_history(&store).await;
    let key = ObjectKey::new("dir/item").unwrap();
    let prefix = ObjectKey::new("dir").unwrap();
    let sibling = ObjectKey::new("dir/item-neighbor").unwrap();
    let body = Bytes::from_static(b"keep");
    assert_eq!(store.erase(&key).await.unwrap(), EraseOutcome::Settled);
    assert_eq!(store.erase(&key).await.unwrap(), EraseOutcome::Settled);
    let remaining = store.list_versions(Some(&prefix), None, 10).await.unwrap();
    assert!(remaining.next.is_none());
    assert_eq!(remaining.entries, entries[3..]);
    assert_eq!(store.read(&sibling, None, &ReadContext::foreground()).await.unwrap(), body);
}

#[tokio::test]
#[ignore = "requires a disposable local MinIO with TLS. Run dev/s3-contract-minio.sh"]
async fn register_contract_over_minio() {
    let MinioBucket { config, client, .. } = create_minio_bucket().await;
    let store = S3Objects::new(client, config.bucket);
    let mut nonce = [0; 16];
    rtdb_effects::system::entropy()
        .fill_bytes(&mut nonce)
        .expect("generate fresh register contract prefix");
    let key = format!("register-contract/{:032x}/head", u128::from_be_bytes(nonce));
    rtdb_log::contract::exercise_registers(&store, &key).await;
}
