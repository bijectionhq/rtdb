//! A storage domain's key home: its two key buckets and its KMS, cloud (S3 buckets under multi-Region AWS KMS keys) or
//! local (directories under one path, with a file KMS).

use std::sync::Arc;

use keyhome::{AwsKms, KeyBucket, Kms, Versioning};
use rtdb_host::KeyHomeMedia;
use rtdb_unit_store::crypt::{BucketKeyService, StorageDomain};
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};

use crate::deployment::{Deployment, KmsKeyArn};

/// The key home of `deployment`'s storage domain.
pub(super) async fn open(deployment: &Deployment) -> Result<KeyHomeMedia> {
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
            let kms = AwsKms::with_replica(kms_client(&keys.kms_key_arn).await, keys.kms_key_arn.as_str().to_owned(),
                kms_client(&keys.replica_kms_key_arn).await, keys.replica_kms_key_arn.as_str().to_owned(), domain.as_str());
            (bucket("primary", &keys.primary_bucket, &keys.kms_key_arn).await?,
             bucket("secondary", &keys.replica_bucket, &keys.replica_kms_key_arn).await?,
             Arc::new(kms))
        }
    };
    Ok(KeyHomeMedia::new(domain, primary, secondary, kms))
}

/// The domain's `BucketKeyService` on its two key media: S3 buckets with KMS clients for each key's region, or
/// directories under one local path.
pub(super) async fn key_service(deployment: &Deployment) -> Result<BucketKeyService> {
    use rtdb_s3::key_bucket::{KmsDomainKey, S3KeyBucket};
    use rtdb_unit_store::crypt::Medium;

    async fn medium(bucket: &str, key: &KmsKeyArn) -> Medium {
        let aws = aws_config::defaults(aws_config::BehaviorVersion::latest())
            .region(aws_config::Region::new(key.region().to_owned())).load().await;
        Medium {
            bucket: Arc::new(S3KeyBucket::new(aws_sdk_s3::Client::new(&aws), bucket)),
            key: Arc::new(KmsDomainKey::new(aws_sdk_kms::Client::new(&aws), key.as_str().to_owned())),
        }
    }
    let domain = StorageDomain::new(deployment.domain())?;
    match deployment {
        Deployment::Local(local) => BucketKeyService::files(domain, local.keys.directory.clone()).await,
        Deployment::Cloud(cloud) => {
            let primary = medium(&cloud.keys.primary_bucket, &cloud.keys.kms_key_arn).await;
            let replica = medium(&cloud.keys.replica_bucket, &cloud.keys.replica_kms_key_arn).await;
            BucketKeyService::open(domain, primary, replica).await
        }
    }
}

fn key_home_error(error: keyhome::Error) -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.server/key-home", format!("The domain's key home does not open: {error}"))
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
}

/// The key-home bucket `bucket`, once S3 reports it has never had a versioning configuration: a deleted
/// key must not survive as an old version (IDEAL §6), so the bucket is declared unversioned only then.
async fn bucket(name: &str, bucket: &str, key: &KmsKeyArn) -> Result<Arc<dyn KeyBucket>> {
    let aws = aws_config::defaults(aws_config::BehaviorVersion::latest())
        .region(aws_config::Region::new(key.region().to_owned())).load().await;
    let client = aws_sdk_s3::Client::new(&aws);
    let versioning = client.get_bucket_versioning().bucket(bucket).send().await
        .map_err(|error| Anomaly::new(AnomalyCategory::Unavailable, "rtdb.server/key-home",
            format!("The key-home bucket {bucket}'s versioning could not be read: {error}")))?;
    require_never_versioned(bucket, &versioning)?;
    Ok(Arc::new(S3KeyHomeBucket {
        name: name.to_owned(),
        bucket: bucket.to_owned(),
        client,
        versioning: Versioning::Unversioned,
    }))
}

async fn kms_client(key: &KmsKeyArn) -> aws_sdk_kms::Client {
    let aws = aws_config::defaults(aws_config::BehaviorVersion::latest())
        .region(aws_config::Region::new(key.region().to_owned())).load().await;
    aws_sdk_kms::Client::new(&aws)
}

/// Refuses a key-home bucket with any versioning configuration, suspended included: a suspended bucket still holds
/// the versions it kept while enabled.
fn require_never_versioned(bucket: &str, versioning: &aws_sdk_s3::operation::get_bucket_versioning::GetBucketVersioningOutput) -> Result<()> {
    if versioning.status().is_some() || versioning.mfa_delete().is_some() {
        return Err(Anomaly::incorrect("rtdb.server/key-home-versioned",
            format!("The key-home bucket {bucket} has a versioning configuration; a key home needs a bucket that was never versioned")));
    }
    Ok(())
}

#[cfg(test)]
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
