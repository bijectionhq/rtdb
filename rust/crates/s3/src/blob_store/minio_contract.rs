use std::{env, fs, net::Ipv4Addr, num::NonZeroUsize, sync::Arc, time::Duration};

use aws_sdk_s3::types::{
    AbortIncompleteMultipartUpload, BucketLifecycleConfiguration, BucketLocationConstraint,
    CreateBucketConfiguration, ExpirationStatus, LifecycleRule, LifecycleRuleFilter,
};
use rtdb_blob::{Holds, IoRegion, Versioning, contract};
use rtdb_budget::memory::MemoryBudget;
use rtdb_net::TcpNetwork;
use rtdb_outbound::{
    AwsHttpClient, HttpClient, Infrastructure, InfrastructureEndpoint, NonZeroTimeout, TrustAnchors,
};
use url::Host;

use super::{build_sdk_client, describe_sdk_error, open_probed, validate_endpoint};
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

#[tokio::test]
#[ignore = "requires a disposable local MinIO with TLS. Run dev/s3-contract-minio.sh"]
async fn blob_store_contract_over_minio() {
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

    let (store, profile) = open_probed(&config, http, credentials, IoRegion::new())
        .await
        .unwrap_or_else(|error| panic!("RTDB S3 open failed: {error}"));
    assert_eq!(store.s3_namespace.region.as_deref(), Some(region.as_str()));
    eprintln!("HeadBucket passed with region {region}");
    assert!(matches!(profile.versioning, Versioning::Versioned(_)));
    eprintln!("GetBucketVersioning passed with versioning enabled");
    assert!(matches!(profile.holds, Holds::Retention(_)));
    eprintln!("GetObjectLockConfiguration passed with object lock enabled");
    assert_eq!(profile.stage_expiry.max_age, Duration::from_secs(86_400));
    eprintln!("GetBucketLifecycleConfiguration passed with a one-day multipart abort rule");
    lifecycle_setup.expect("PutBucketLifecycleConfiguration must succeed");

    contract::exercise(store.as_ref(), "blob-contract").await;
}
