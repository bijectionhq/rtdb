//! Bounded point reads of the home cell's admission records.

#[path = "registers_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod registers_step;

use std::time::Duration;

use aws_sdk_s3::{
    config::{http::HttpResponse, timeout::TimeoutConfig}, error::{ProvideErrorMetadata, SdkError},
    operation::get_object::GetObjectError, primitives::ByteStream,
};
use rtdb_blob::{ObjectKey, RegisterSpace, StorageRoot};
use rtdb_domain::cell_account::AccountId;
use rtdb_value::error::{Anomaly, Result};

const MAX_RECORD_BYTES: i64 = 4096;
/// What the body of one record may take after its headers. The limits of the SDK end at them.
const BODY_LIMIT: Duration = Duration::from_secs(10);

/// `client` with a limit on every request, as `logkeeper_net::S3Objects` sets it: a limit that the client names is kept, and
/// one that it lacks is set. The SDK alone bounds only the connect, so a peer that never answers would hold its caller.
pub fn bounded(client: &aws_sdk_s3::Client) -> aws_sdk_s3::Client {
    let held = client.config().timeout_config();
    let limit = |named: fn(&TimeoutConfig) -> Option<Duration>, ours: u64| held.and_then(named).unwrap_or(Duration::from_secs(ours));
    let limits = TimeoutConfig::builder()
        .connect_timeout(limit(TimeoutConfig::connect_timeout, 3))
        .read_timeout(limit(TimeoutConfig::read_timeout, 10))
        .operation_attempt_timeout(limit(TimeoutConfig::operation_attempt_timeout, 15))
        .operation_timeout(limit(TimeoutConfig::operation_timeout, 45))
        .build();
    aws_sdk_s3::Client::from_conf(client.config().to_builder().timeout_config(limits).build())
}

pub struct S3IssuerRegisters {
    client: aws_sdk_s3::Client,
    bucket: String,
    owner: AccountId,
}

impl S3IssuerRegisters {
    pub fn new(client: aws_sdk_s3::Client, bucket: String, owner: AccountId) -> Self {
        Self { client: bounded(&client), bucket, owner }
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
        let (has_len, len) = registers_step::declared_len(object.content_length());
        if !crate::aws_step::register_size_valid(has_len, len, MAX_RECORD_BYTES) {
            return Err(unavailable("Invalid issuer register size"));
        }
        tokio::time::timeout(BODY_LIMIT, whole_record(object.body)).await
            .map_err(|_| unavailable("The issuer register's body did not end in time"))?
            .map(Some)
    }
}

/// The bytes of one record, counted as they arrive: a body may go on past the length that its headers declare.
async fn whole_record(mut body: ByteStream) -> Result<Vec<u8>> {
    let mut record = Vec::new();
    while let Some(chunk) = body.next().await {
        record.extend_from_slice(&chunk.map_err(unavailable)?);
        let read = registers_step::arrived_len(record.len());
        if !crate::aws_step::register_size_valid(true, read, MAX_RECORD_BYTES) {
            return Err(unavailable("Invalid issuer register size"));
        }
    }
    Ok(record)
}

/// A point read that returned no object. Only S3's own 404 `NoSuchKey` answer is absence. A refusal of the caller's
/// authority (`logkeeper_net::s3_denied`: any 401 or 403, and a token, key or signature code under any status) is the one
/// typed storage permission denial, definite and never retried: the issuer never lists to turn a denial into absence, so a
/// record Control has not provisioned refuses issuance as a denial instead of reading as missing. Anything else is a
/// retryable issuance outage.
fn unread(error: &SdkError<GetObjectError, HttpResponse>, key: &str) -> Result<Option<Vec<u8>>> {
    let status = error.raw_response().map(|response| response.status().as_u16());
    if logkeeper_net::s3_denied(status, error.as_service_error().and_then(ProvideErrorMetadata::code)) {
        return Err(Anomaly::from(rtdb_blob::Error::PermissionDenied { key: key.to_owned(), message: error.to_string() }));
    }
    match status {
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
    fn a_refused_token_or_signature_is_a_denial_under_any_status() {
        let coded = |code: &str| GetObjectError::generic(ErrorMetadata::builder().code(code).build());
        for (status, code) in [
            (401, "Unauthorized"), (400, "ExpiredToken"), (400, "InvalidToken"), (400, "TokenRefreshRequired"),
            (404, "InvalidAccessKeyId"), (503, "SignatureDoesNotMatch"),
        ] {
            let denied = unread(&failed(status, coded(code)), KEY).unwrap_err();
            assert_eq!(denied.code, rtdb_blob::error::PERMISSION_DENIED, "{status} {code}");
        }
        assert_eq!(unread(&failed(400, coded("InvalidRequest")), KEY).unwrap_err().code, crate::errors::ISSUANCE);
    }

    #[tokio::test]
    async fn a_record_that_goes_on_past_the_limit_is_refused() {
        let limit = usize::try_from(MAX_RECORD_BYTES).unwrap();
        assert_eq!(whole_record(ByteStream::from(vec![7; limit])).await.unwrap().len(), limit);
        assert_eq!(whole_record(ByteStream::from(vec![7; limit + 1])).await.unwrap_err().code, crate::errors::ISSUANCE);
    }

    #[test]
    fn a_client_without_limits_gets_them_and_keeps_its_own() {
        use aws_sdk_s3::config::{BehaviorVersion, Region};

        let config = || aws_sdk_s3::Config::builder().behavior_version(BehaviorVersion::latest()).region(Region::new("us-east-1"));
        let limits = |config: aws_sdk_s3::config::Builder| {
            bounded(&aws_sdk_s3::Client::from_conf(config.build())).config().timeout_config().unwrap().clone()
        };
        let ours = limits(config());
        assert!(ours.read_timeout().is_some() && ours.operation_attempt_timeout().is_some() && ours.operation_timeout().is_some());
        let named = TimeoutConfig::builder().operation_timeout(Duration::from_secs(7)).build();
        assert_eq!(limits(config().timeout_config(named)).operation_timeout(), Some(Duration::from_secs(7)));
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
