//! A storage domain's key home: its two key buckets and its KMS, cloud (S3 buckets under multi-Region AWS KMS keys) or
//! local (directories under one path, with a file KMS).

use std::sync::Arc;

use keyhome::{AwsKms, Kms};
use logkeeper_net::{S3Objects, SharedHttpClient};
use logkeeper_proto::{Bucket, Versioning};
use rtdb_effects::Effects;
use rtdb_host::KeyHomeMedia;
use rtdb_keys::{BucketKeyService, StorageDomain};
use rtdb_value::error::{Anomaly, Result};

use crate::deployment::{Cloud, Deployment, KmsKeyArn};

mod companion;
use companion::CompanionBucket;

/// The key home of `deployment`'s storage domain.
pub(super) async fn open(deployment: &Deployment, effects: &Effects) -> Result<KeyHomeMedia> {
    open_domain(deployment, StorageDomain::new(deployment.domain())?, effects).await
}

pub(super) async fn open_domain(deployment: &Deployment, domain: StorageDomain, effects: &Effects) -> Result<KeyHomeMedia> {
    let (primary, secondary, kms): (Arc<dyn Bucket>, Arc<dyn Bucket>, Arc<dyn Kms>) = match deployment {
        Deployment::Local(local) => {
            let path = &local.keys.directory;
            let kms = keyhome::FileKms::open(path.join("kms.key")).map_err(key_home_error)?;
            (Arc::new(keyhome::FileKeyBucket::new("primary", path.join("primary"))),
             Arc::new(keyhome::FileKeyBucket::new("secondary", path.join("secondary"))),
             Arc::new(kms))
        }
        Deployment::Cloud(cloud) => {
            let keys = &cloud.keys;
            let http = SharedHttpClient::new(super::aws_http(effects)?);
            let primary = regional_config(http.clone(), &keys.kms_key_arn).await;
            let replica = regional_config(http, &keys.replica_kms_key_arn).await;
            let kms = AwsKms::with_replica(
                aws_sdk_kms::Client::new(&primary), keys.kms_key_arn.as_str().to_owned(),
                aws_sdk_kms::Client::new(&replica), keys.replica_kms_key_arn.as_str().to_owned(), domain.as_str(),
            );
            (bucket(&keys.primary_bucket, &primary).await?,
             bucket(&keys.replica_bucket, &replica).await?,
             Arc::new(kms))
        }
    };
    if primary.name() == secondary.name() {
        return Err(key_home_error(keyhome::Error::Invalid("the key home needs two distinct buckets".into())));
    }
    Ok(KeyHomeMedia::new(domain, primary, secondary, kms))
}

/// Recovery history uses the region and transport grant of the replica key home.
pub(super) async fn recovery_history(cloud: &Cloud, effects: &Effects) -> Result<rtdb_log::recovery_history::RecoveryHistory> {
    let http = SharedHttpClient::new(super::aws_http(effects)?);
    let replica = regional_config(http, &cloud.keys.replica_kms_key_arn).await;
    let bucket = S3Objects::new(aws_sdk_s3::Client::new(&replica), &cloud.recovery_history_bucket);
    Ok(rtdb_log::recovery_history::RecoveryHistory::new(Arc::new(bucket)))
}

/// The domain's `BucketKeyService` on its two key media: S3 buckets with KMS clients for each key's region, or
/// directories under one local path.
pub(super) async fn key_service(deployment: &Deployment, effects: &Effects) -> Result<BucketKeyService> {
    use rtdb_s3::key_bucket::KmsDomainKey;
    use rtdb_keys::Medium;

    async fn medium(http: SharedHttpClient, bucket: &str, key: &KmsKeyArn) -> Medium {
        let aws = regional_config(http, key).await;
        Medium {
            bucket: Arc::new(CompanionBucket::new(aws_sdk_s3::Client::new(&aws), bucket)),
            key: Arc::new(KmsDomainKey::new(aws_sdk_kms::Client::new(&aws), key.as_str().to_owned())),
        }
    }
    let domain = StorageDomain::new(deployment.domain())?;
    match deployment {
        Deployment::Local(local) => BucketKeyService::files(domain, local.keys.directory.clone()).await,
        Deployment::Cloud(cloud) => {
            let http = SharedHttpClient::new(super::aws_http(effects)?);
            let primary = medium(http.clone(), &cloud.keys.primary_bucket, &cloud.keys.kms_key_arn).await;
            let replica = medium(http, &cloud.keys.replica_bucket, &cloud.keys.replica_kms_key_arn).await;
            BucketKeyService::open(domain, primary, replica).await
        }
    }
}

fn key_home_error(error: keyhome::Error) -> Anomaly {
    if let keyhome::Error::Denied { operation, object } = error {
        return rtdb_log::log_error(logkeeper_contract::Refusal::StorageDenied { operation, object });
    }
    Anomaly::from_code(crate::errors::KEY_HOME, format!("The domain's key home does not open: {error}"))
}

async fn bucket(name: &str, aws: &aws_config::SdkConfig) -> Result<Arc<dyn Bucket>> {
    let bucket = S3Objects::new(aws_sdk_s3::Client::new(aws), name);
    let versioning = bucket.versioning().await.map_err(|error| key_home_error(error.into()))?;
    require_unversioned(name, versioning)?;
    Ok(Arc::new(bucket))
}

async fn regional_config(http: SharedHttpClient, key: &KmsKeyArn) -> aws_config::SdkConfig {
    aws_config::defaults(aws_config::BehaviorVersion::latest())
        .http_client(http)
        .region(aws_config::Region::new(key.region().to_owned()))
        .load().await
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
    use rtdb_identity::{ClientDomain, NodeIdentity, NodeSubject, PoolAddress, PoolRole, local::LocalAuthority, subject::logkeeper::LogkeeperSubjectCodec};
    use rtdb_net::{Acceptance, MemoryNetwork, NetAddress, Network};
    use rtdb_outbound::{AwsHttpClient, HttpClient, Infrastructure, InfrastructureEndpoint, NonZeroTimeout, TrustAnchors};
    use rtdb_value::names::NodeId;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::{AwsKms, Kms, SharedHttpClient, require_unversioned};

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
            rtdb_effects::system::wall(), Duration::from_secs(3600), LogkeeperSubjectCodec,
            ClientDomain::new("example.test").unwrap(),
        ).unwrap();
        let subject = NodeSubject {
            node: NodeId::new(uuid::Uuid::new_v4()).unwrap(),
            scope: PoolAddress::new("cell", "kms").unwrap(),
            role: PoolRole::Member,
        };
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
