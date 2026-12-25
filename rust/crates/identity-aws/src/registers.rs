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
            .customize().interceptor(logkeeper_net::CompleteS3Read)
            .send()
            .await
        {
            Ok(object) => object,
            Err(error) => return unread(&error, &key),
        };
        let (has_len, len) = match object.content_length() {
            Some(len) => (true, len),
            None => (false, 0),
        };
        if !crate::aws_step::register_size_valid(has_len, len, MAX_RECORD_BYTES) {
            return Err(unavailable("Invalid issuer register size"));
        }
        let bytes = object.body.collect().await.map_err(unavailable)?.into_bytes();
        Ok(Some(bytes.to_vec()))
    }
}

/// A point read that returned no object. Only S3's own 404 `NoSuchKey` answer is absence. A 403 is the one typed storage
/// permission denial, definite and never retried: the issuer never lists to turn a denial into absence, so a record
/// Control has not provisioned refuses issuance as a denial instead of reading as missing. Anything else is a retryable
/// issuance outage.
fn unread(error: &SdkError<GetObjectError, HttpResponse>, key: &str) -> Result<Option<Vec<u8>>> {
    match error.raw_response().map(|response| response.status().as_u16()) {
        Some(403) => Err(Anomaly::from(rtdb_blob::Error::PermissionDenied {
            key: key.to_owned(), message: error.to_string(),
        })),
        Some(404) if matches!(error.as_service_error(), Some(GetObjectError::NoSuchKey(_))) => Ok(None),
        _ => Err(unavailable(error)),
    }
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

    #[test]
    fn a_no_such_key_body_cannot_override_the_http_status() {
        for (status, code) in [(403, rtdb_blob::error::PERMISSION_DENIED), (503, crate::errors::ISSUANCE)] {
            let error = failed(status, GetObjectError::NoSuchKey(NoSuchKey::builder().build()));
            assert_eq!(unread(&error, KEY).unwrap_err().code, code);
        }
    }

    #[tokio::test]
    async fn issuer_registers_require_the_whole_object() {
        use aws_sdk_s3::config::{BehaviorVersion, Credentials, Region};
        use aws_smithy_runtime_api::client::{
            http::{HttpConnector, HttpConnectorFuture, SharedHttpConnector, http_client_fn},
            orchestrator::HttpRequest,
        };

        #[derive(Debug)]
        struct Answer(u16);
        impl HttpConnector for Answer {
            fn call(&self, _: HttpRequest) -> HttpConnectorFuture {
                let mut response = HttpResponse::new(StatusCode::try_from(self.0).unwrap(), SdkBody::from("record"));
                response.headers_mut().insert("content-length", "6");
                HttpConnectorFuture::new(async move { Ok(response) })
            }
        }

        for status in [206, 200] {
            let config = aws_sdk_s3::Config::builder()
                .behavior_version(BehaviorVersion::latest())
                .region(Region::new("us-east-1"))
                .credentials_provider(Credentials::new("fixture", "secret", None, None, "test"))
                .http_client(http_client_fn(move |_, _| SharedHttpConnector::new(Answer(status))))
                .build();
            let registers = S3IssuerRegisters::new(
                aws_sdk_s3::Client::from_conf(config), "fixture-bucket".into(), AccountId::parse("000011112222").unwrap(),
            );
            let read = registers.read("record").await;
            if status == 200 {
                assert_eq!(read.unwrap().unwrap(), b"record");
            } else {
                assert_eq!(read.unwrap_err().code, crate::errors::ISSUANCE);
            }
        }
    }
}
