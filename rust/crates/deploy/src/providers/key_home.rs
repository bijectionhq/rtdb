//! A storage domain's two key homes, RTDB's and that of the log. Each has two key buckets and a KMS of its own, cloud (S3
//! buckets under multi-Region AWS KMS keys) or local (directories under one path, with a file KMS).

use std::sync::Arc;

use {keyhome::{AwsKms, Kms}, bijection_object_store::Versioning};
use bijection_object_store::s3::S3Objects;
use rtdb_host::{KeyHomeMedia, LogKeyMedia};
use rtdb_identity_aws::network::{Aws, AwsService};
use rtdb_keys::{BucketKeyService, KeyBucket, keyrings::HomeMedium};
use rtdb_domain::storage_domain::StorageDomain;
use rtdb_value::error::{Anomaly, Result};

use super::Bound;
use crate::deployment::{Cloud, Deployment, KmsKeyArn, KmsKeyHome};

#[path = "key_home_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod key_home_step;
use key_home_step as step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod key_home_w41_step;
use key_home_w41_step::Holder;

mod companion;
use companion::CompanionBucket;

/// The key home of `deployment`'s storage domain.
pub(super) async fn open(bound: &Bound<'_>) -> Result<KeyHomeMedia> {
    open_domain(bound, StorageDomain::new(bound.deployment().domain())?).await
}

pub(super) async fn open_domain(bound: &Bound<'_>, domain: StorageDomain) -> Result<KeyHomeMedia> {
    let (primary, secondary, medium, kms) = home_of(bound, &domain, Holder::Domain)?;
    Ok(KeyHomeMedia::new(domain, primary, secondary, medium, kms, bound.effects()))
}

/// The key home of the log of `deployment`'s storage domain. Only a process that seals or opens log records has rights
/// there, so no other one calls this.
pub(super) async fn open_log(bound: &Bound<'_>) -> Result<LogKeyMedia> {
    let domain = StorageDomain::new(bound.deployment().domain())?;
    let (primary, secondary, medium, kms) = home_of(bound, &domain, Holder::Log)?;
    Ok(LogKeyMedia::new(domain, primary, secondary, medium, kms, bound.effects()))
}

/// The home of `holder` on the media of the deployment, once its two buckets are known to be two.
fn home_of(bound: &Bound<'_>, domain: &StorageDomain, holder: Holder) -> Result<Home> {
    distinct(match bound.deployment() {
        Deployment::Local(local) => local_home(bound, &directory(&local.keys.directory, holder))?,
        Deployment::Cloud(cloud) => cloud_home(bound, cloud_keys(cloud, holder), domain)?,
    })
}

fn directory(named: &std::path::Path, holder: Holder) -> std::path::PathBuf {
    if key_home_w41_step::lies_below(holder) { named.join(step::log_directory()) } else { named.to_path_buf() }
}

fn cloud_keys(cloud: &Cloud, holder: Holder) -> &KmsKeyHome {
    match holder {
        Holder::Domain => &cloud.keys,
        Holder::Log => &cloud.log.keys,
    }
}

fn distinct(home: Home) -> Result<Home> {
    match step::bucket_conflict(home.0.name(), home.1.name()) {
        Some(reason) => Err(key_home_error(keyhome::Error::Invalid(reason.into()))),
        None => Ok(home),
    }
}

type Home = (Arc<dyn bijection_object_store::Bucket>, Arc<dyn bijection_object_store::Bucket>, HomeMedium, Arc<dyn Kms>);

fn local_home(bound: &Bound<'_>, path: &std::path::Path) -> Result<Home> {
    let sync = super::keyhome_sync_policy()?;
    let kms = keyhome::FileKms::open(path.join(step::kms_file()), bound.effects().entropy().clone()).map_err(key_home_error)?;
    let primary = step::primary_directory();
    let replica = step::replica_directory();
    Ok((Arc::new(logkeeper_objects_fs::FileKeyBucket::with_tree(primary, path.join(primary), sync, logkeeper_proto::SEGMENT_TREE, Arc::clone(bound.effects().monotonic()))),
        Arc::new(logkeeper_objects_fs::FileKeyBucket::with_tree(replica, path.join(replica), sync, logkeeper_proto::SEGMENT_TREE, Arc::clone(bound.effects().monotonic()))),
        HomeMedium::LocalFiles, Arc::new(kms)))
}

type Route<'a> = (&'a str, &'a KmsKeyArn);

fn routes(keys: &KmsKeyHome) -> (Route<'_>, Route<'_>) {
    step::pair_media(keys.primary_bucket.as_str(), keys.replica_bucket.as_str(), &keys.kms_key_arn, &keys.replica_kms_key_arn)
}

/// It asks neither bucket anything, so an outage of the recovery region does not stop it. The key home that is opened over
/// them reads whether each keeps versions, the replica at the latest before the first key is put there.
fn cloud_home(bound: &Bound<'_>, keys: &KmsKeyHome, domain: &StorageDomain) -> Result<Home> {
    let aws = bound.aws()?;
    let ((primary, key), (replica, backup)) = routes(keys);
    let kms = AwsKms::with_replica(
        kms_client(aws, key)?, key.as_str().to_owned(),
        kms_client(aws, backup)?, backup.as_str().to_owned(), domain.as_str(),
    );
    Ok((bucket(bound, primary, key)?, bucket(bound, replica, backup)?,
        HomeMedium::ObjectStore {
            primary: generations(bound, primary, key)?,
            replica: generations(bound, replica, backup)?,
        },
        Arc::new(kms)))
}

/// Recovery history uses the replica key home's region, scoped to its own bucket's origins.
pub(super) fn recovery_history(cloud: &Cloud, bound: &Bound<'_>) -> Result<rtdb_log::recovery_history::RecoveryHistory> {
    let (name, key) = step::history_route(cloud.recovery_history_bucket.as_str(), routes(&cloud.keys));
    let bucket = objects(bound, name, key)?;
    Ok(rtdb_log::recovery_history::RecoveryHistory::new(Arc::new(bucket)))
}

/// One key bucket as the generations are kept in it, which also reads the bucket's settings.
fn generations(bound: &Bound<'_>, bucket: &str, key: &KmsKeyArn) -> Result<Arc<dyn KeyBucket>> {
    Ok(Arc::new(CompanionBucket::new(s3_client(bound.aws()?, bucket, key)?, bucket, Arc::clone(bound.effects().monotonic()))))
}

/// One key bucket's generation medium: the bucket in its KMS key's region, under that key.
pub(super) fn medium(bound: &Bound<'_>, bucket: &str, key: &KmsKeyArn) -> Result<rtdb_keys::Medium> {
    Ok(rtdb_keys::Medium {
        bucket: generations(bound, bucket, key)?,
        keystore: Arc::new(rtdb_aws_dr::key_bucket::KmsKeystore::new(kms_client(bound.aws()?, key)?, key.as_str().to_owned())),
    })
}

/// The domain's `BucketKeyService` on its two key media: S3 buckets with KMS clients for each key's region, or
/// directories under one local path.
pub(super) async fn key_service(bound: &Bound<'_>) -> Result<BucketKeyService> {
    let domain = StorageDomain::new(bound.deployment().domain())?;
    match bound.deployment() {
        Deployment::Local(local) => BucketKeyService::files(domain, local.keys.directory.clone(), super::apple_sync()?.into(), bound.effects()).await,
        Deployment::Cloud(cloud) => {
            let ((name, key), (other, backup)) = routes(&cloud.keys);
            let primary = medium(bound, name, key)?;
            let replica = medium(bound, other, backup)?;
            BucketKeyService::open(domain, primary, replica, bound.effects()).await
        }
    }
}

fn key_home_error(error: keyhome::Error) -> Anomaly {
    if let keyhome::Error::Denied { operation, object } = error {
        return rtdb_log::log_error(logkeeper_proto::Cause::StorageDenied { access: logkeeper_proto::StorageAccess::of(operation.changes()), object });
    }
    Anomaly::from_code(crate::errors::KEY_HOME, format!("The domain's key home does not open: {error}"))
}

/// The objects of one bucket, in the region that its KMS key's ARN names.
pub(super) fn objects(bound: &Bound<'_>, name: &str, key: &KmsKeyArn) -> Result<S3Objects> {
    Ok(S3Objects::new(s3_client(bound.aws()?, name, key)?, name, Arc::clone(bound.effects().monotonic())))
}

fn bucket(bound: &Bound<'_>, name: &str, key: &KmsKeyArn) -> Result<Arc<dyn bijection_object_store::Bucket>> {
    Ok(Arc::new(objects(bound, name, key)?))
}

/// One key bucket for a reader of that bucket alone. No key home checks it, so this refuses one that may keep versions.
pub(super) async fn lone_bucket(bound: &Bound<'_>, name: &str, key: &KmsKeyArn) -> Result<Arc<dyn bijection_object_store::Bucket>> {
    let bucket = bucket(bound, name, key)?;
    require_unversioned(name, bucket.versioning().await.map_err(|error| key_home_error(error.into()))?)?;
    Ok(bucket)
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
    let versioned = match versioning {
        Versioning::Unversioned => Some(false),
        Versioning::Versioned => Some(true),
        Versioning::Unknown => None,
    };
    if step::unversioned(versioned) {
        Ok(())
    } else {
        Err(Anomaly::from_code(crate::errors::KEY_HOME_VERSIONED,
            format!("The key-home bucket {bucket} needs a never-versioned guarantee")))
    }
}

#[cfg(test)]
mod key_home_bucket_tests {
    use std::{num::NonZeroUsize, sync::Arc, time::{Duration, SystemTime}};

    use bijection_object_store::Versioning;
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_identity::{ClientDomain, NodeIdentity, NodeSubject, PoolAddress, local::LocalAuthority, UrnSubjectCodec};
    use rtdb_net::{Acceptance, MemoryNetwork, NetAddress, Network};
    use rtdb_outbound::{AwsHttpClient, HttpClient, Infrastructure, InfrastructureEndpoint, NonZeroTimeout, TrustAnchors};
    use rtdb_domain::names::NodeId;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use aws_smithy_runtime_api::client::http::SharedHttpClient;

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
        let authority = LocalAuthority::serving(rtdb_effects::system::entropy().as_ref(),
            rtdb_effects::system::wall(), Duration::from_secs(3600), UrnSubjectCodec::logkeeper(),
            ClientDomain::new("example.test").unwrap(),
        ).unwrap();
        let subject = NodeSubject::member(
            NodeId::new(uuid::Uuid::new_v4()).unwrap(),
            PoolAddress::new("cell", "kms").unwrap(),
        );
        let identity = NodeIdentity::obtain(rtdb_effects::system::entropy().as_ref(), &authority.caller(subject), authority.trust(), SystemTime::now()).await.unwrap();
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
            let wrapped = kms.wrap(b"segment", &logkeeper_primitives::Key32::new([7; 32])).await.unwrap();
            assert_eq!(wrapped.as_slice(), b"wrapped");
        };
        tokio::time::timeout(timeout, async { tokio::join!(serve, wrap) }).await.unwrap();
    }
}
