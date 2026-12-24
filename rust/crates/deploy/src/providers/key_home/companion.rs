//! Adapts the shared conditional bucket to companion generation custody.

use async_trait::async_trait;
use aws_sdk_s3::error::ProvideErrorMetadata;
use bytes::Bytes;
use logkeeper_net::S3Objects;
use logkeeper_proto::{Bucket, Condition, Objects, RegisterError, Versioning};
use rtdb_keys::bucket::{BucketPosture, KeyBucket};
use rtdb_value::error::{Anomaly, BusyKind, Kind, Result, UnavailableKind};

pub(super) struct CompanionBucket {
    objects: S3Objects,
    client: aws_sdk_s3::Client,
}

impl CompanionBucket {
    pub(super) fn new(client: aws_sdk_s3::Client, bucket: &str) -> Self {
        Self { objects: S3Objects::new(client.clone(), bucket), client }
    }
}

fn posture_error(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(rtdb_s3::errors::KEY_BUCKET, error.to_string())
}

fn object_error(error: RegisterError) -> Anomaly {
    match error {
        RegisterError::Busy | RegisterError::Lost => Anomaly::from_code(
            Kind::Busy(BusyKind::Busy).code(),
            "The key bucket is contended",
        ),
        RegisterError::Ambiguous => Anomaly::from_code(
            Kind::Unavailable(UnavailableKind::OutcomeUnknown).code(),
            "The key bucket write has an unknown outcome",
        ),
        RegisterError::Denied { operation, object } => rtdb_log::log_error(
            logkeeper_contract::Refusal::StorageDenied { operation, object },
        ),
        RegisterError::Unprovisioned { object } => posture_error(format!("Required key bucket object {object} is missing")),
        RegisterError::Failed(message) => posture_error(message),
        RegisterError::Refused { code, detail } => posture_error(format!("{code}: {detail}")),
    }
}

#[async_trait]
impl KeyBucket for CompanionBucket {
    async fn posture(&self) -> Result<BucketPosture> {
        let head = self
            .client
            .head_bucket()
            .bucket(self.objects.name())
            .send()
            .await
            .map_err(posture_error)?;
        let region = head
            .bucket_region()
            .filter(|region| !region.is_empty())
            .map(str::to_owned)
            .ok_or_else(|| {
                Anomaly::from_code(
                    rtdb_s3::errors::KEY_BUCKET_ANSWER,
                    "S3 HeadBucket returned no bucket region header",
                )
            })?;
        let versioning = self.objects.versioning().await.map_err(object_error)?;
        let replication = match self
            .client
            .get_bucket_replication()
            .bucket(self.objects.name())
            .send()
            .await
        {
            Ok(_) => true,
            Err(error) if error.code() == Some("ReplicationConfigurationNotFoundError") => false,
            Err(error) => return Err(posture_error(error)),
        };
        let object_lock = match self
            .client
            .get_object_lock_configuration()
            .bucket(self.objects.name())
            .send()
            .await
        {
            Ok(output) => output
                .object_lock_configuration()
                .and_then(|configuration| configuration.object_lock_enabled())
                .is_some(),
            Err(error) if error.code() == Some("ObjectLockConfigurationNotFoundError") => false,
            Err(error) => return Err(posture_error(error)),
        };
        Ok(BucketPosture {
            versioning_never_enabled: matches!(versioning, Versioning::Unversioned),
            region,
            replication,
            object_lock,
            object_store: Some(self.objects.name().to_owned()),
        })
    }

    async fn get(&self, name: &str) -> Result<Option<Vec<u8>>> {
        Ok(self.objects.get(name).await.map_err(object_error)?.map(|(bytes, _)| bytes.to_vec()))
    }

    async fn create(&self, name: &str, bytes: &[u8]) -> Result<bool> {
        match self.objects.put_if(name, Bytes::copy_from_slice(bytes), Condition::Absent).await {
            Ok(_) => Ok(true),
            Err(RegisterError::Lost) => Ok(false),
            Err(error) => Err(object_error(error)),
        }
    }

    async fn replace(&self, name: &str, bytes: &[u8]) -> Result<()> {
        let condition = match self.objects.get(name).await.map_err(object_error)? {
            Some((stored, _)) if stored.as_ref() == bytes => return Ok(()),
            Some((_, tag)) => Condition::Matches(tag),
            None => Condition::Absent,
        };
        self.objects.put_if(name, Bytes::copy_from_slice(bytes), condition).await.map(drop).map_err(object_error)
    }
}
