//! Adapts the shared conditional bucket to companion generation custody.

use std::sync::Arc;

use rtdb_value::error::public;
use async_trait::async_trait;
use aws_sdk_s3::error::{ProvideErrorMetadata, SdkError};
use bytes::Bytes;
use bijection_object_store::s3::S3Objects;
use bijection_object_store::{Bucket, Condition, Objects, RegisterError, Versioning};
use rtdb_keys::bucket::{BucketPosture, KeyBucket};
use rtdb_s3::acts;
use rtdb_value::error::{Anomaly, BusyKind, Kind, Result};

#[path = "companion_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod companion_step;
use companion_step::{self as step, Write};

pub(super) struct CompanionBucket {
    objects: S3Objects,
    client: aws_sdk_s3::Client,
}

impl CompanionBucket {
    pub(super) fn new(client: aws_sdk_s3::Client, bucket: &str, clock: Arc<dyn bijection_effects::Monotonic>) -> Self {
        let client = rtdb_s3::registers::bounded(&client);
        Self { objects: S3Objects::new(client.clone(), bucket, clock), client }
    }

    async fn region(&self) -> Result<String> {
        let head = acts::head_bucket(&self.client)
            .bucket(self.objects.name())
            .send()
            .await
            .map_err(|error| self.setting_error(&error))?;
        step::bucket_region(head.bucket_region().map(|region| (region, region.len())))
            .map(str::to_owned)
            .ok_or_else(|| {
                Anomaly::from_code(
                    crate::errors::KEY_BUCKET_ANSWER,
                    "S3 HeadBucket returned no bucket region header",
                )
            })
    }

    async fn replication(&self) -> Result<bool> {
        match acts::get_bucket_replication(&self.client).bucket(self.objects.name()).send().await {
            Ok(_) => Ok(true),
            Err(error) => {
                let missing = names_missing(&error, "ReplicationConfigurationNotFoundError");
                step::absent_setting(error, missing).map_err(|error| self.setting_error(&error))
            }
        }
    }

    async fn object_lock(&self) -> Result<bool> {
        match acts::get_object_lock_configuration(&self.client).bucket(self.objects.name()).send().await {
            Ok(output) => Ok(step::object_lock(output.object_lock_configuration()
                .map(|config| config.object_lock_enabled().is_some()))),
            Err(error) => {
                let missing = names_missing(&error, "ObjectLockConfigurationNotFoundError");
                step::absent_setting(error, missing).map_err(|error| self.setting_error(&error))
            }
        }
    }

    /// A bucket setting that was not read. A denial is as definite here as it is for an object.
    fn setting_error<E: ProvideErrorMetadata>(&self, error: &SdkError<E>) -> Anomaly {
        if denied(error) {
            return denied_object(bijection_object_store::ObjectOperation::Versioning, self.objects.name());
        }
        posture_error(error)
    }
}

fn denied<E: ProvideErrorMetadata>(error: &SdkError<E>) -> bool {
    bijection_object_store::s3_denied(
        error.raw_response().map(|response| response.status().as_u16()),
        error.as_service_error().and_then(ProvideErrorMetadata::code),
    )
}

/// Whether S3 says that the bucket has no such configuration, which a denied caller is never told.
fn names_missing<E: ProvideErrorMetadata>(error: &SdkError<E>, code: &str) -> bool {
    !denied(error) && error.as_service_error().and_then(ProvideErrorMetadata::code) == Some(code)
}

fn posture_error(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::KEY_BUCKET, error.to_string())
}

fn write_error(ambiguous: bool) -> Anomaly {
    let (code, message) = step::write_failure(
        ambiguous,
        (Kind::Busy(BusyKind::Busy).code(), "The key bucket is contended"),
        (public::OUTCOME_UNKNOWN.code(), "The key bucket write has an unknown outcome"),
    );
    Anomaly::from_code(code, message)
}

fn denied_object(operation: bijection_object_store::ObjectOperation, object: &str) -> Anomaly {
    Anomaly::from_code(rtdb_log::errors::LOG_SCOPE, format!("Access denied for {operation:?} on {object}"))
}

fn object_error(error: RegisterError) -> Anomaly {
    match error {
        RegisterError::Busy | RegisterError::Lost => write_error(false),
        RegisterError::Ambiguous => write_error(true),
        RegisterError::Denied { operation, object } => denied_object(operation, &object),
        RegisterError::Unprovisioned { object } => posture_error(format!("Required key bucket object {object} is missing")),
        RegisterError::Failed(message) => posture_error(message),
    }
}

#[async_trait]
impl KeyBucket for CompanionBucket {
    async fn posture(&self) -> Result<BucketPosture> {
        let region = self.region().await?;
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

#[cfg(test)]
mod tests {
    use aws_sdk_s3::{
        config::{BehaviorVersion, Region, http::HttpResponse}, error::ErrorMetadata,
        operation::get_bucket_replication::GetBucketReplicationError, primitives::SdkBody,
    };

    use super::*;

    const MISSING: &str = "ReplicationConfigurationNotFoundError";

    fn failed(status: u16, code: &str) -> SdkError<GetBucketReplicationError> {
        SdkError::service_error(
            GetBucketReplicationError::generic(ErrorMetadata::builder().code(code).build()),
            HttpResponse::new(status.try_into().unwrap(), SdkBody::empty()),
        )
    }

    #[test]
    fn a_denied_bucket_setting_is_a_definite_denial_and_never_an_absent_setting() {
        let config = aws_sdk_s3::Config::builder().behavior_version(BehaviorVersion::latest()).region(Region::new("us-east-1")).build();
        let bucket = CompanionBucket::new(aws_sdk_s3::Client::from_conf(config), "keys", rtdb_effects::system::monotonic());
        for (status, code) in [(401, "Unauthorized"), (403, "AccessDenied"), (403, MISSING), (400, "ExpiredToken"), (400, "InvalidToken")] {
            let error = failed(status, code);
            assert!(!names_missing(&error, MISSING), "{status} {code}");
            assert_eq!(bucket.setting_error(&error).retry(), rtdb_value::error::Retry::Never, "{status} {code}");
        }
        assert!(names_missing(&failed(404, MISSING), MISSING));
        assert_eq!(bucket.setting_error(&failed(503, "SlowDown")).code, crate::errors::KEY_BUCKET);
    }
}
