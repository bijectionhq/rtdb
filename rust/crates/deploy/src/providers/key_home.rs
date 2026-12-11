//! A storage domain's key home: its two key buckets and its KMS, cloud (S3 buckets under multi-Region AWS KMS keys) or
//! local (directories under one path, with a file KMS).

use std::sync::Arc;

use keyhome::{AwsKms, KeyBucket, Kms, Versioning};
use logkeeper_net::SharedHttpClient;
use rtdb_effects::Effects;
use rtdb_host::KeyHomeMedia;
use rtdb_keys::{BucketKeyService, StorageDomain};
use rtdb_value::error::{Anomaly, Result};

use crate::deployment::{Deployment, KmsKeyArn};

/// The key home of `deployment`'s storage domain.
pub(super) async fn open(deployment: &Deployment, effects: &Effects) -> Result<KeyHomeMedia> {
    let domain = StorageDomain::new(deployment.domain())?;
    let (primary, secondary, kms): (Arc<dyn KeyBucket>, Arc<dyn KeyBucket>, Arc<dyn Kms>) = match deployment {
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
            (bucket("primary", &keys.primary_bucket, &primary).await?,
             bucket("secondary", &keys.replica_bucket, &replica).await?,
             Arc::new(kms))
        }
    };
    Ok(KeyHomeMedia::new(domain, primary, secondary, kms))
}

/// The domain's `BucketKeyService` on its two key media: S3 buckets with KMS clients for each key's region, or
/// directories under one local path.
pub(super) async fn key_service(deployment: &Deployment, effects: &Effects) -> Result<BucketKeyService> {
    use rtdb_s3::key_bucket::{KmsDomainKey, S3KeyBucket};
    use rtdb_keys::Medium;

    async fn medium(http: SharedHttpClient, bucket: &str, key: &KmsKeyArn) -> Medium {
        let aws = regional_config(http, key).await;
        Medium {
            bucket: Arc::new(S3KeyBucket::new(aws_sdk_s3::Client::new(&aws), bucket)),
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
    Anomaly::from_code(crate::errors::KEY_HOME, format!("The domain's key home does not open: {error}"))
}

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
    fn list<'a>(&'a self, prefix: &'a str) -> futures::future::BoxFuture<'a, keyhome::Result<Vec<String>>> {
        Box::pin(async move {
            if !prefix.ends_with('/') {
                return Err(keyhome::Error::Invalid(format!("key prefix {prefix:?}")));
            }
            let mut keys = Vec::new();
            let mut continuation = None;
            loop {
                let page = self.client.list_objects_v2().bucket(&self.bucket).prefix(prefix)
                    .set_continuation_token(continuation.clone()).send().await
                    .map_err(|error| keyhome::Error::Unavailable(error.to_string()))?;
                for object in page.contents() {
                    let path = object.key().filter(|path| path.starts_with(prefix))
                        .ok_or_else(|| keyhome::Error::Unavailable(format!("{} returned an invalid object while listing {prefix}", self.name)))?;
                    keys.push(path.to_owned());
                }
                if page.is_truncated() != Some(true) {
                    return Ok(keys);
                }
                let next = page.next_continuation_token()
                    .filter(|next| !next.is_empty() && Some(*next) != continuation.as_deref())
                    .ok_or_else(|| keyhome::Error::Unavailable(format!("{} returned no advancing continuation for {prefix}", self.name)))?;
                continuation = Some(next.to_owned());
            }
        })
    }
}

/// The key-home bucket `bucket`, once S3 reports it has never had a versioning configuration: a deleted
/// key must not survive as an old version (IDEAL §6), so the bucket is declared unversioned only then.
async fn bucket(name: &str, bucket: &str, aws: &aws_config::SdkConfig) -> Result<Arc<dyn KeyBucket>> {
    let client = aws_sdk_s3::Client::new(aws);
    let versioning = client.get_bucket_versioning().bucket(bucket).send().await
        .map_err(|error| Anomaly::from_code(crate::errors::KEY_HOME, format!("The key-home bucket {bucket}'s versioning could not be read: {error}")))?;
    require_never_versioned(bucket, &versioning)?;
    Ok(Arc::new(S3KeyHomeBucket {
        name: name.to_owned(),
        bucket: bucket.to_owned(),
        client,
        versioning: Versioning::Unversioned,
    }))
}

async fn regional_config(http: SharedHttpClient, key: &KmsKeyArn) -> aws_config::SdkConfig {
    aws_config::defaults(aws_config::BehaviorVersion::latest())
        .http_client(http)
        .region(aws_config::Region::new(key.region().to_owned()))
        .load().await
}

/// Refuses a key-home bucket with any versioning configuration, suspended included: a suspended bucket still holds
/// the versions it kept while enabled.
fn require_never_versioned(bucket: &str, versioning: &aws_sdk_s3::operation::get_bucket_versioning::GetBucketVersioningOutput) -> Result<()> {
    if versioning.status().is_some() || versioning.mfa_delete().is_some() {
        return Err(Anomaly::from_code(crate::errors::KEY_HOME_VERSIONED, format!("The key-home bucket {bucket} has a versioning configuration; a key home needs a bucket that was never versioned")));
    }
    Ok(())
}

#[cfg(test)]
mod key_home_bucket_tests {
    use std::{num::NonZeroUsize, sync::Arc, time::{Duration, SystemTime}};

    use aws_sdk_s3::{operation::get_bucket_versioning::GetBucketVersioningOutput, types::{BucketVersioningStatus, MfaDeleteStatus}};
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_identity::{ClientDomain, NodeIdentity, NodeSubject, PoolAddress, PoolRole, local::LocalAuthority, subject::logkeeper::LogkeeperSubjectCodec};
    use rtdb_net::{Acceptance, MemoryNetwork, NetAddress, Network};
    use rtdb_outbound::{AwsHttpClient, HttpClient, Infrastructure, InfrastructureEndpoint, NonZeroTimeout, TrustAnchors};
    use rtdb_value::names::NodeId;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::{AwsKms, Kms, SharedHttpClient, require_never_versioned};

    #[test]
    fn a_key_home_bucket_that_was_ever_versioned_is_refused() {
        assert!(require_never_versioned("keys", &GetBucketVersioningOutput::builder().build()).is_ok());
        for versioning in [
            GetBucketVersioningOutput::builder().status(BucketVersioningStatus::Enabled).build(),
            GetBucketVersioningOutput::builder().status(BucketVersioningStatus::Suspended).build(),
            GetBucketVersioningOutput::builder().mfa_delete(MfaDeleteStatus::Disabled).build(),
        ] {
            assert_eq!(require_never_versioned("keys", &versioning).unwrap_err().code.name, "rtdb.server/key-home-versioned", "{versioning:?}");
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
