//! Bounded point reads of the home cell's admission records.

use aws_sdk_s3::{config::http::HttpResponse, error::SdkError, operation::get_object::GetObjectError};
use rtdb_blob::{ObjectKey, RegisterSpace, StorageRoot};
use rtdb_domain::cell_account::AccountId;
use rtdb_value::error::{Anomaly, Result};

const MAX_RECORD_BYTES: i64 = 4096;

pub struct S3IssuerRegisters {
    client: aws_sdk_s3::Client,
    bucket: String,
    owner: AccountId,
}

impl S3IssuerRegisters {
    pub fn new(client: aws_sdk_s3::Client, bucket: String, owner: AccountId) -> Self {
        Self { client, bucket, owner }
    }

    pub async fn read(&self, relative_key: &str) -> Result<Option<Vec<u8>>> {
        let mount = RegisterSpace::physical_prefix(&StorageRoot::root())?;
        let key = mount.join(&ObjectKey::new(relative_key)?)?.to_string();
        let object = match self.client.get_object()
            .bucket(&self.bucket)
            .expected_bucket_owner(self.owner.as_str())
            .key(&key)
            .send()
            .await
        {
            Ok(object) => object,
            Err(error) => return unread(&error, &key),
        };
        if !matches!(object.content_length(), Some(1..=MAX_RECORD_BYTES)) {
            return Err(unavailable("Invalid issuer register size"));
        }
        let bytes = object.body.collect().await.map_err(unavailable)?.into_bytes();
        Ok(Some(bytes.to_vec()))
    }
}

/// A point read that returned no object. Only S3's own `NoSuchKey` answer is absence. A 403 is the one typed storage
/// permission denial, definite and never retried: the issuer never lists to turn a denial into absence, so a record
/// Control has not provisioned refuses issuance as a denial instead of reading as missing. Anything else is a retryable
/// issuance outage.
fn unread(error: &SdkError<GetObjectError, HttpResponse>, key: &str) -> Result<Option<Vec<u8>>> {
    if matches!(error.as_service_error(), Some(GetObjectError::NoSuchKey(_))) {
        return Ok(None);
    }
    if error.raw_response().is_some_and(|response| response.status().as_u16() == 403) {
        return Err(Anomaly::from(rtdb_blob::Error::PermissionDenied { key: key.to_owned(), message: error.to_string() }));
    }
    Err(unavailable(error))
}

fn unavailable(message: impl std::fmt::Display) -> Anomaly {
    super::unavailable(crate::errors::ISSUANCE, message)
}

#[cfg(test)]
mod tests {
    use aws_sdk_s3::{error::ErrorMetadata, primitives::SdkBody, types::error::NoSuchKey};
    use aws_smithy_runtime_api::http::StatusCode;
    use rtdb_value::error::Retry;

    use super::*;

    const KEY: &str = "registers/rtdb/cell/c1/cell-admin/rtdb-identity/member-account/000011112222";

    fn failed(status: u16, error: GetObjectError) -> SdkError<GetObjectError, HttpResponse> {
        SdkError::service_error(error, HttpResponse::new(StatusCode::try_from(status).unwrap(), SdkBody::empty()))
    }

    fn access_denied() -> GetObjectError {
        GetObjectError::generic(ErrorMetadata::builder().code("AccessDenied").build())
    }

    #[test]
    fn a_denied_point_read_is_the_definite_storage_denial_and_never_absence() {
        let denied = unread(&failed(403, access_denied()), KEY).unwrap_err();
        assert_eq!(denied.code, rtdb_blob::error::PERMISSION_DENIED);
        assert_eq!(denied.retry(), Retry::Never);
        assert_eq!(denied.context["key"], KEY);
    }

    #[test]
    fn only_the_providers_own_no_such_key_answer_reads_as_absence() {
        assert_eq!(unread(&failed(404, GetObjectError::NoSuchKey(NoSuchKey::builder().build())), KEY).unwrap(), None);
        let outage = unread(&failed(503, GetObjectError::generic(ErrorMetadata::builder().code("SlowDown").build())), KEY).unwrap_err();
        assert_eq!(outage.code, crate::errors::ISSUANCE);
        assert_ne!(outage.retry(), Retry::Never);
    }
}
