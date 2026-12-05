//! Amazon S3 key buckets and KMS multi-Region domain keys.
//!
//! The buckets are provisioned by infrastructure as code with versioning
//! never enabled, no replication, no Object Lock and an SCP that denies
//! `PutBucketVersioning` and `PutBucketReplication` on them. `posture` reads
//! what the provider reports so `qualification()` can refuse drift.

use std::{collections::HashMap, fmt};

use async_trait::async_trait;
use aws_sdk_kms::{
    primitives::Blob,
    types::{KeySpec, KeyState, KeyUsageType},
};
use aws_sdk_s3::{
    error::{ProvideErrorMetadata, SdkError},
    operation::get_object::GetObjectError,
    primitives::ByteStream,
};
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use zeroize::Zeroizing;

use super::{BucketPosture, DomainKey, EncryptionContext, KeyBucket, KeyPosture};

fn unavailable(code: &'static str, error: impl fmt::Display) -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, code, error.to_string())
}

/// One key bucket in one region.
pub struct S3KeyBucket {
    client: aws_sdk_s3::Client,
    bucket: String,
}

impl S3KeyBucket {
    /// `client` must be configured for the bucket's region.
    pub fn new(client: aws_sdk_s3::Client, bucket: impl Into<String>) -> Self {
        Self {
            client,
            bucket: bucket.into(),
        }
    }
}

#[async_trait]
impl KeyBucket for S3KeyBucket {
    async fn posture(&self) -> Result<BucketPosture> {
        let location = self
            .client
            .get_bucket_location()
            .bucket(&self.bucket)
            .send()
            .await
            .map_err(|error| unavailable("rtdb.crypt/key-bucket", error))?;
        let region = location
            .location_constraint()
            .map(|constraint| constraint.as_str().to_owned())
            .filter(|constraint| !constraint.is_empty())
            .unwrap_or_else(|| "us-east-1".to_owned());
        let versioning = self
            .client
            .get_bucket_versioning()
            .bucket(&self.bucket)
            .send()
            .await
            .map_err(|error| unavailable("rtdb.crypt/key-bucket", error))?;
        let replication = match self
            .client
            .get_bucket_replication()
            .bucket(&self.bucket)
            .send()
            .await
        {
            Ok(_) => true,
            Err(error) if error.code() == Some("ReplicationConfigurationNotFoundError") => false,
            Err(error) => return Err(unavailable("rtdb.crypt/key-bucket", error)),
        };
        let object_lock = match self
            .client
            .get_object_lock_configuration()
            .bucket(&self.bucket)
            .send()
            .await
        {
            Ok(output) => output
                .object_lock_configuration()
                .and_then(|configuration| configuration.object_lock_enabled())
                .is_some(),
            Err(error) if error.code() == Some("ObjectLockConfigurationNotFoundError") => false,
            Err(error) => return Err(unavailable("rtdb.crypt/key-bucket", error)),
        };
        Ok(BucketPosture {
            versioning_never_enabled: versioning.status().is_none(),
            region,
            replication,
            object_lock,
        })
    }

    async fn get(&self, name: &str) -> Result<Option<Vec<u8>>> {
        match self
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(name)
            .send()
            .await
        {
            Ok(output) => {
                let bytes = output
                    .body
                    .collect()
                    .await
                    .map_err(|error| unavailable("rtdb.crypt/key-bucket", error))?;
                Ok(Some(bytes.into_bytes().to_vec()))
            }
            Err(SdkError::ServiceError(error))
                if matches!(error.err(), GetObjectError::NoSuchKey(_)) =>
            {
                Ok(None)
            }
            Err(error) => Err(unavailable("rtdb.crypt/key-bucket", error)),
        }
    }

    async fn create(&self, name: &str, bytes: &[u8]) -> Result<bool> {
        match self
            .client
            .put_object()
            .bucket(&self.bucket)
            .key(name)
            .if_none_match("*")
            .body(ByteStream::from(bytes.to_vec()))
            .send()
            .await
        {
            Ok(_) => Ok(true),
            Err(SdkError::ServiceError(error)) if error.raw().status().as_u16() == 412 => Ok(false),
            Err(error) => Err(unavailable("rtdb.crypt/key-bucket", error)),
        }
    }

    async fn replace(&self, name: &str, bytes: &[u8]) -> Result<()> {
        self.client
            .put_object()
            .bucket(&self.bucket)
            .key(name)
            .body(ByteStream::from(bytes.to_vec()))
            .send()
            .await
            .map(|_| ())
            .map_err(|error| unavailable("rtdb.crypt/key-bucket", error))
    }
}

/// One region's replica of a storage domain's multi-Region KMS key.
pub struct KmsDomainKey {
    client: aws_sdk_kms::Client,
    key_arn: String,
}

impl KmsDomainKey {
    /// `client` must be configured for the region `key_arn` names.
    pub fn new(client: aws_sdk_kms::Client, key_arn: impl Into<String>) -> Self {
        Self {
            client,
            key_arn: key_arn.into(),
        }
    }

    fn context(context: &EncryptionContext) -> HashMap<String, String> {
        context
            .iter()
            .map(|(key, value)| ((*key).to_owned(), value.clone()))
            .collect()
    }
}

#[async_trait]
impl DomainKey for KmsDomainKey {
    async fn posture(&self) -> Result<KeyPosture> {
        let output = self
            .client
            .describe_key()
            .key_id(&self.key_arn)
            .send()
            .await
            .map_err(|error| unavailable("rtdb.crypt/domain-key", error))?;
        let metadata = output.key_metadata().ok_or_else(|| {
            Anomaly::fault("rtdb.crypt/domain-key", "KMS described no key metadata")
        })?;
        let region = metadata
            .arn()
            .and_then(|arn| arn.split(':').nth(3))
            .unwrap_or_default()
            .to_owned();
        Ok(KeyPosture {
            key_id: metadata.key_id().to_owned(),
            region,
            multi_region: metadata.multi_region() == Some(true),
            enabled: metadata.enabled() && metadata.key_state() == Some(&KeyState::Enabled),
            symmetric: metadata.key_usage() == Some(&KeyUsageType::EncryptDecrypt)
                && metadata.key_spec() == Some(&KeySpec::SymmetricDefault),
        })
    }

    async fn encrypt(&self, plaintext: &[u8], context: &EncryptionContext) -> Result<Vec<u8>> {
        let output = self
            .client
            .encrypt()
            .key_id(&self.key_arn)
            .plaintext(Blob::new(plaintext.to_vec()))
            .set_encryption_context(Some(Self::context(context)))
            .send()
            .await
            .map_err(|error| unavailable("rtdb.crypt/domain-key", error))?;
        output
            .ciphertext_blob()
            .map(|blob| blob.as_ref().to_vec())
            .ok_or_else(|| Anomaly::fault("rtdb.crypt/domain-key", "KMS returned no ciphertext"))
    }

    async fn decrypt(
        &self,
        ciphertext: &[u8],
        context: &EncryptionContext,
    ) -> Result<Zeroizing<Vec<u8>>> {
        let output = self
            .client
            .decrypt()
            .key_id(&self.key_arn)
            .ciphertext_blob(Blob::new(ciphertext.to_vec()))
            .set_encryption_context(Some(Self::context(context)))
            .send()
            .await
            .map_err(|error| unavailable("rtdb.crypt/domain-key", error))?;
        output
            .plaintext()
            .map(|blob| Zeroizing::new(blob.as_ref().to_vec()))
            .ok_or_else(|| Anomaly::fault("rtdb.crypt/domain-key", "KMS returned no plaintext"))
    }
}
