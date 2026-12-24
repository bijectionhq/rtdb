//! A storage domain's key home: its two key buckets and its KMS, cloud (S3 buckets under multi-Region AWS KMS keys) or
//! local (directories under one path, with a file KMS).

use std::sync::Arc;

use keyhome::{AwsKms, Kms};
use logkeeper_net::S3Objects;
use logkeeper_proto::{Bucket, Versioning};
use rtdb_host::KeyHomeMedia;
use rtdb_identity_aws::network::{Aws, AwsService};
use rtdb_keys::{BucketKeyService, KeyBucket, StorageDomain, keyrings::HomeMedium};
use rtdb_value::error::{Anomaly, Result};

use super::Bound;
use crate::deployment::{Cloud, Deployment, KmsKeyArn};

mod companion;
use companion::CompanionBucket;

/// The key home of `deployment`'s storage domain.
pub(super) async fn open(bound: &Bound<'_>) -> Result<KeyHomeMedia> {
    open_domain(bound, StorageDomain::new(bound.deployment().domain())?).await
}

pub(super) async fn open_domain(bound: &Bound<'_>, domain: StorageDomain) -> Result<KeyHomeMedia> {
    let (primary, secondary, medium, kms): (Arc<dyn Bucket>, Arc<dyn Bucket>, HomeMedium, Arc<dyn Kms>) = match bound.deployment() {
        Deployment::Local(local) => {
            let path = &local.keys.directory;
            let sync = super::keyhome_sync_policy()?;
            let kms = keyhome::FileKms::open(path.join("kms.key"), bound.effects().entropy().clone()).map_err(key_home_error)?;
            (Arc::new(keyhome::FileKeyBucket::with_sync_policy("primary", path.join("primary"), sync)),
             Arc::new(keyhome::FileKeyBucket::with_sync_policy("secondary", path.join("secondary"), sync)),
             HomeMedium::LocalFiles,
             Arc::new(kms))
        }
        Deployment::Cloud(cloud) => {
            let keys = &cloud.keys;
            let aws = bound.aws()?;
            let kms = AwsKms::with_replica(
                kms_client(aws, &keys.kms_key_arn)?, keys.kms_key_arn.as_str().to_owned(),
                kms_client(aws, &keys.replica_kms_key_arn)?, keys.replica_kms_key_arn.as_str().to_owned(), domain.as_str(),
            );
            (bucket(aws, &keys.primary_bucket, &keys.kms_key_arn).await?,
             bucket(aws, &keys.replica_bucket, &keys.replica_kms_key_arn).await?,
             HomeMedium::ObjectStore {
                 primary: generations(aws, &keys.primary_bucket, &keys.kms_key_arn)?,
                 replica: generations(aws, &keys.replica_bucket, &keys.replica_kms_key_arn)?,
             },
             Arc::new(kms))
        }
    };
    if primary.name() == secondary.name() {
        return Err(key_home_error(keyhome::Error::Invalid("the key home needs two distinct buckets".into())));
    }
    Ok(KeyHomeMedia::new(domain, primary, secondary, medium, kms, bound.effects()))
}

/// Recovery history uses the replica key home's region, scoped to its own bucket's origins.
pub(super) fn recovery_history(cloud: &Cloud, aws: &Aws) -> Result<rtdb_log::recovery_history::RecoveryHistory> {
    let bucket = S3Objects::new(s3_client(aws, &cloud.recovery_history_bucket, &cloud.keys.replica_kms_key_arn)?,
        &cloud.recovery_history_bucket);
    Ok(rtdb_log::recovery_history::RecoveryHistory::new(Arc::new(bucket)))
}

/// One key bucket as the generations are kept in it, which also reads the bucket's settings.
fn generations(aws: &Aws, bucket: &str, key: &KmsKeyArn) -> Result<Arc<dyn KeyBucket>> {
    Ok(Arc::new(CompanionBucket::new(s3_client(aws, bucket, key)?, bucket)))
}

/// One key bucket's generation medium: the bucket in its KMS key's region, under that key.
pub(super) fn medium(aws: &Aws, bucket: &str, key: &KmsKeyArn) -> Result<rtdb_keys::Medium> {
    Ok(rtdb_keys::Medium {
        bucket: generations(aws, bucket, key)?,
        key: Arc::new(rtdb_s3::key_bucket::KmsDomainKey::new(kms_client(aws, key)?, key.as_str().to_owned())),
    })
}

/// The domain's `BucketKeyService` on its two key media: S3 buckets with KMS clients for each key's region, or
/// directories under one local path.
pub(super) async fn key_service(bound: &Bound<'_>) -> Result<BucketKeyService> {
    let domain = StorageDomain::new(bound.deployment().domain())?;
    match bound.deployment() {
        Deployment::Local(local) => BucketKeyService::files(domain, local.keys.directory.clone(), bound.effects()).await,
        Deployment::Cloud(cloud) => {
            let aws = bound.aws()?;
            let primary = medium(aws, &cloud.keys.primary_bucket, &cloud.keys.kms_key_arn)?;
            let replica = medium(aws, &cloud.keys.replica_bucket, &cloud.keys.replica_kms_key_arn)?;
            BucketKeyService::open(domain, primary, replica, bound.effects()).await
        }
    }
}

fn key_home_error(error: keyhome::Error) -> Anomaly {
    if let keyhome::Error::Denied { operation, object } = error {
        return rtdb_log::log_error(logkeeper_contract::Refusal::StorageDenied { operation, object });
    }
    Anomaly::from_code(crate::errors::KEY_HOME, format!("The domain's key home does not open: {error}"))
}

pub(super) async fn bucket(aws: &Aws, name: &str, key: &KmsKeyArn) -> Result<Arc<dyn Bucket>> {
    let bucket = S3Objects::new(s3_client(aws, name, key)?, name);
    let versioning = bucket.versioning().await.map_err(|error| key_home_error(error.into()))?;
    require_unversioned(name, versioning)?;
    Ok(Arc::new(bucket))
}

/// An S3 client for one key-home bucket, in the region its KMS key's ARN names, admitting only that bucket's origins.
pub(super) fn s3_client(aws: &Aws, bucket: &str, key: &KmsKeyArn) -> Result<aws_sdk_s3::Client> {
    Ok(aws_sdk_s3::Client::new(&aws.sdk_config(AwsService::S3 { bucket }, key.region())?))
}

/// A KMS client in the region the key's ARN names, admitting only that region's KMS origins.
pub(super) fn kms_client(aws: &Aws, key: &KmsKeyArn) -> Result<aws_sdk_kms::Client> {
    Ok(aws_sdk_kms::Client::new(&aws.sdk_config(AwsService::Kms, key.region())?))
}

fn require_unversioned(bucket: &str, versioning: Versioning) -> Result<()> {
    match versioning {
        Versioning::Unversioned => Ok(()),
        Versioning::Versioned | Versioning::Unknown => Err(Anomaly::from_code(crate::errors::KEY_HOME_VERSIONED,
            format!("The key-home bucket {bucket} needs a never-versioned guarantee"))),
    }
}

#[cfg(test)]
mod key_home_bucket_tests {
    use std::{num::NonZeroUsize, sync::Arc, time::{Duration, SystemTime}};

    use logkeeper_proto::Versioning;
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_identity::{ClientDomain, NodeIdentity, NodeSubject, PoolAddress, local::LocalAuthority, UrnSubjectCodec};
    use rtdb_net::{Acceptance, MemoryNetwork, NetAddress, Network};
    use rtdb_outbound::{AwsHttpClient, HttpClient, Infrastructure, InfrastructureEndpoint, NonZeroTimeout, TrustAnchors};
    use rtdb_domain::names::NodeId;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use logkeeper_net::SharedHttpClient;

    use super::{AwsKms, Kms, require_unversioned};

    #[test]
    fn a_key_home_bucket_that_was_ever_versioned_is_refused() {
        assert!(require_unversioned("keys", Versioning::Unversioned).is_ok());
        for versioning in [Versioning::Versioned, Versioning::Unknown] {
            assert_eq!(require_unversioned("keys", versioning).unwrap_err().code.name, "rtdb.server/key-home-versioned", "{versioning:?}");
        }
    }

    #[tokio::test]
    async fn logkeeper_key_wrap_uses_the_injected_pinned_transport() {
        let timeout = Duration::from_secs(5);
        let authority = LocalAuthority::serving(
            rtdb_effects::system::wall(), Duration::from_secs(3600), UrnSubjectCodec::logkeeper(),
            ClientDomain::new("example.test").unwrap(),
        ).unwrap();
        let subject = NodeSubject::member(
            NodeId::new(uuid::Uuid::new_v4()).unwrap(),
            PoolAddress::new("cell", "kms").unwrap(),
        );
        let identity = NodeIdentity::obtain(&authority.caller(subject), authority.trust(), SystemTime::now()).await.unwrap();
        let acceptance = Acceptance::Tls(Arc::new(identity.server_only_config().unwrap()));
        let network = Arc::new(MemoryNetwork::new(rtdb_effects::system::monotonic()));
        let mut listener = network.bind(NetAddress::memory("kms.example.test:443")).await.unwrap();
        let origin = "https://kms.example.test";
        let anchors = TrustAnchors::new(vec![authority.root().as_ref().to_vec()]).unwrap();
        let grant = Infrastructure::new(network, vec![InfrastructureEndpoint::new(origin, Some(anchors)).unwrap()], None).unwrap();
        let http = SharedHttpClient::new(AwsHttpClient::new(
            HttpClient::new(grant, MemoryBudget::new(1 << 20)),
            NonZeroTimeout::new(timeout).unwrap(), NonZeroUsize::new(1 << 20).unwrap(),
        ));

        let config = aws_sdk_kms::config::Builder::new()
            .behavior_version(aws_config::BehaviorVersion::latest())
            .region(aws_config::Region::new("us-east-1"))
            .credentials_provider(aws_sdk_kms::config::Credentials::new("fixture", "test-secret", None, None, "test"))
            .endpoint_url(origin)
            .http_client(http)
            .build();
        let kms = AwsKms::new(aws_sdk_kms::Client::from_conf(config), "fixture-key", "domain");
        let serve = async {
            let mut connection = listener.accept().await.unwrap().secure_server(&acceptance, timeout).await.unwrap();
            let mut headers = Vec::new();
            while !headers.ends_with(b"\r\n\r\n") { headers.push(connection.read_u8().await.unwrap()); }
            let headers = String::from_utf8(headers).unwrap().to_ascii_lowercase();
            assert!(headers.contains("\r\nx-amz-target: trentservice.encrypt\r\n"));
            assert!(headers.contains("\r\nauthorization: aws4-hmac-sha256 credential=fixture/"));
            let body = r#"{"CiphertextBlob":"d3JhcHBlZA=="}"#;
            connection.write_all(format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/x-amz-json-1.1\r\nContent-Length: {}\r\n\r\n{body}", body.len(),
            ).as_bytes()).await.unwrap();
        };
        let wrap = async {
            let wrapped = kms.wrap(b"segment", &keyhome::Key32::new([7; 32])).await.unwrap();
            assert_eq!(wrapped.as_slice(), b"wrapped");
        };
        tokio::time::timeout(timeout, async { tokio::join!(serve, wrap) }).await.unwrap();
    }
}
