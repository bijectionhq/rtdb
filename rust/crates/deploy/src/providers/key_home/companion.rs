//! Adapts the shared conditional bucket to companion generation custody.

use async_trait::async_trait;
use aws_sdk_s3::error::ProvideErrorMetadata;
use bytes::Bytes;
use logkeeper_net::S3Objects;
use logkeeper_proto::{Bucket, Condition, Objects, RegisterError, Versioning};
use rtdb_keys::bucket::{BucketPosture, KeyBucket};
use rtdb_s3::acts;
use rtdb_value::error::{Anomaly, BusyKind, Kind, Result, UnavailableKind};

#[path = "companion_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod companion_step;
use companion_step::{self as step, Write};

pub(super) struct CompanionBucket {
    objects: S3Objects,
    client: aws_sdk_s3::Client,
}

impl CompanionBucket {
    pub(super) fn new(client: aws_sdk_s3::Client, bucket: &str) -> Self {
        Self { objects: S3Objects::new(client.clone(), bucket), client }
    }

    async fn replication(&self) -> Result<bool> {
        match acts::get_bucket_replication(&self.client).bucket(self.objects.name()).send().await {
            Ok(_) => Ok(true),
            Err(error) => {
                let missing = error.code() == Some("ReplicationConfigurationNotFoundError");
                step::absent_setting(error, missing).map_err(posture_error)
            }
        }
    }

    async fn object_lock(&self) -> Result<bool> {
        match acts::get_object_lock_configuration(&self.client).bucket(self.objects.name()).send().await {
            Ok(output) => Ok(step::object_lock(output.object_lock_configuration()
                .map(|config| config.object_lock_enabled().is_some()))),
            Err(error) => {
                let missing = error.code() == Some("ObjectLockConfigurationNotFoundError");
                step::absent_setting(error, missing).map_err(posture_error)
            }
        }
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
        let head = acts::head_bucket(&self.client)
            .bucket(self.objects.name())
            .send()
            .await
            .map_err(posture_error)?;
        let region = head
            .bucket_region()
            .filter(|region| step::region_present(region.len()))
            .map(str::to_owned)
            .ok_or_else(|| {
                Anomaly::from_code(
                    rtdb_s3::errors::KEY_BUCKET_ANSWER,
                    "S3 HeadBucket returned no bucket region header",
                )
            })?;
        let versioning = self.objects.versioning().await.map_err(object_error)?;
        let versioned = match versioning {
            Versioning::Unversioned => Some(false),
            Versioning::Versioned => Some(true),
            Versioning::Unknown => None,
        };
        let replication = self.replication().await?;
        let object_lock = self.object_lock().await?;
        Ok(BucketPosture {
            versioning_never_enabled: step::never_versioned(versioned),
            region,
            replication,
            object_lock,
            object_store: Some(self.objects.name().to_owned()),
        })
    }

    async fn get(&self, name: &str) -> Result<Option<Vec<u8>>> {
        let read = self.objects.get(name).await.map_err(object_error)?;
        Ok(step::contents(read).map(|bytes| bytes.to_vec()))
    }

    async fn create(&self, name: &str, bytes: &[u8]) -> Result<bool> {
        let result = self.objects.put_if(name, Bytes::copy_from_slice(bytes), Condition::Absent).await.map(drop);
        let lost = matches!(&result, Err(RegisterError::Lost));
        step::created(result, lost).map_err(object_error)
    }

    async fn replace(&self, name: &str, bytes: &[u8]) -> Result<()> {
        let read = self.objects.get(name).await.map_err(object_error)?;
        let condition = match step::replacement(read.map(|(stored, tag)| (stored.as_ref() == bytes, tag))) {
            Write::Skip => return Ok(()),
            Write::Replace(tag) => Condition::Matches(tag),
            Write::Create => Condition::Absent,
        };
        self.objects.put_if(name, Bytes::copy_from_slice(bytes), condition).await.map(drop).map_err(object_error)
    }
}
