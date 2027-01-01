//! Bounded point reads of complete register objects under a bucket-owner constraint.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod registers_w44_step;
use registers_w44_step::{self as step, ReadFailure};

use std::sync::Arc;
use bijection_effects::Monotonic;
use std::time::Duration;

use aws_sdk_s3::{
    config::{http::HttpResponse, timeout::TimeoutConfig}, error::{ProvideErrorMetadata, SdkError},
    operation::get_object::GetObjectError, primitives::ByteStream,
};
use rtdb_unit_contract::{ObjectKey, StorageRoot};
use rtdb_blob::RegisterSpace;
use rtdb_value::error::{Anomaly, Result};

/// What the body of one record may take after its headers. The limits of the SDK end at them.
const BODY_LIMIT: Duration = Duration::from_secs(10);

/// `client` with a limit on every request, as `bijection_object_store::s3::S3Objects` sets it: a limit that the client names is kept, and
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

pub struct RegisterReader {
    client: aws_sdk_s3::Client,
    bucket: String,
    owner: String,
    clock: Arc<dyn Monotonic>,
}

impl RegisterReader {
    pub fn new(client: aws_sdk_s3::Client, bucket: String, owner: String, clock: Arc<dyn Monotonic>) -> Self {
        Self { client: bounded(&client), bucket, owner, clock }
    }

    pub async fn read(&self, relative_key: &str, valid_size: fn(Option<i64>) -> bool) -> Result<Option<Vec<u8>>> {
        let mount = RegisterSpace::physical_prefix(&StorageRoot::root())?;
        let key = mount.join(&ObjectKey::new(relative_key)?)?.to_string();
        let object = match self.client.get_object()
            .bucket(&self.bucket)
            .expected_bucket_owner(self.owner.as_str())
            .key(&key)
            .customize().interceptor(bijection_object_store::s3::CompleteS3Read)
            .send()
            .await
        {
            Ok(object) => object,
            Err(error) => return unread(&error, &key),
        };
        self.read_body(object.content_length(), object.body, valid_size).await
    }

    async fn read_body(&self, declared: Option<i64>, body: ByteStream, valid_size: fn(Option<i64>) -> bool) -> Result<Option<Vec<u8>>> {
        if !valid_size(declared) {
            return Err(unavailable("Invalid issuer register size"));
        }
        let timed = bijection_effects::within(self.clock.as_ref(), BODY_LIMIT, whole_record(body, valid_size)).await;
        let record = step::body_result(timed)
            .map_err(|error| match error {
                Some(error) => error,
                None => unavailable("The register's body did not end in time"),
            })?;
        if !step::complete_length(declared, record.len()) {
            return Err(unavailable("The register body differs from its declared length"));
        }
        Ok(Some(record))
    }
}

/// The bytes of one record, counted as they arrive: a body may go on past the length that its headers declare.
async fn whole_record(mut body: ByteStream, valid_size: fn(Option<i64>) -> bool) -> Result<Vec<u8>> {
    let mut first = None;
    let mut record = Vec::new();
    while let Some(chunk) = body.next().await {
        let chunk = chunk.map_err(unavailable)?;
        if chunk.is_empty() {
            continue;
        }
        if let Some(head) = first.take() {
            record = Vec::from(head);
        }
        if !valid_size(step::extended_size(record.len(), chunk.len())) {
            return Err(unavailable("Invalid register size"));
        }
        if record.is_empty() {
            first = Some(chunk);
        } else {
            record.extend_from_slice(&chunk);
        }
    }
    // A retryable stream can keep its own references to a single chunk.
    // Release them before asking Bytes to give us its allocation.
    drop(body);
    Ok(first.map_or(record, Vec::from))
}

/// A point read that returned no object. Only S3's own 404 `NoSuchKey` answer is absence. A refusal of the caller's
/// authority (`bijection_object_store::s3_denied`: any 401 or 403, and a token, key or signature code under any status) is the one
/// typed storage permission denial, definite and never retried: the issuer never lists to turn a denial into absence, so a
/// record Control has not provisioned refuses issuance as a denial instead of reading as missing. Anything else is a
/// retryable issuance outage.
fn unread(error: &SdkError<GetObjectError, HttpResponse>, key: &str) -> Result<Option<Vec<u8>>> {
    let status = error.raw_response().map(|response| response.status().as_u16());
    let service = error.as_service_error();
    let denied = bijection_object_store::s3_denied(status, service.and_then(ProvideErrorMetadata::code));
    match step::read_failure(status, denied, matches!(service, Some(GetObjectError::NoSuchKey(_)))) {
        ReadFailure::Denied => Err(Anomaly::from(rtdb_unit_contract::Error::PermissionDenied { key: key.to_owned(), message: error.to_string() })),
        ReadFailure::Absent => Ok(None),
        ReadFailure::Unavailable => Err(unavailable(error)),
    }
}

fn unavailable(message: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(rtdb_unit_contract::error::REMOTE, message.to_string())
}

#[cfg(test)]
mod tests {
    use aws_sdk_s3::{error::ErrorMetadata, primitives::SdkBody, types::error::NoSuchKey};
    use aws_smithy_runtime_api::http::StatusCode;
    use rtdb_value::error::Retry;

    use super::*;

    const MAX_RECORD_BYTES: i64 = 4096;
    fn valid_size(length: Option<i64>) -> bool { matches!(length, Some(1..=MAX_RECORD_BYTES)) }

    const KEY: &str = "registers/rtdb/cell/c1/cell-admin/rtdb-identity-records/member-account/000011112222";

    fn failed(status: u16, error: GetObjectError) -> SdkError<GetObjectError, HttpResponse> {
        SdkError::service_error(error, HttpResponse::new(StatusCode::try_from(status).unwrap(), SdkBody::empty()))
    }

    fn access_denied() -> GetObjectError {
        GetObjectError::generic(ErrorMetadata::builder().code("AccessDenied").build())
    }

    #[test]
    fn a_denied_point_read_is_the_definite_storage_denial_and_never_absence() {
        let denied = unread(&failed(403, access_denied()), KEY).unwrap_err();
        assert_eq!(denied.code, rtdb_unit_contract::error::PERMISSION_DENIED);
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
            assert_eq!(denied.code, rtdb_unit_contract::error::PERMISSION_DENIED, "{status} {code}");
        }
        assert_eq!(unread(&failed(400, coded("InvalidRequest")), KEY).unwrap_err().code, rtdb_unit_contract::error::REMOTE);
    }

    #[test]
    fn denial_overrides_even_a_not_found_status_and_body() {
        assert!(matches!(step::read_failure(Some(404), true, true), ReadFailure::Denied));
        assert!(matches!(step::read_failure(None, false, true), ReadFailure::Unavailable));
        let unnamed = GetObjectError::generic(ErrorMetadata::builder().code("NotFound").build());
        assert_eq!(unread(&failed(404, unnamed), KEY).unwrap_err().code, rtdb_unit_contract::error::REMOTE);
    }

    #[test]
    fn a_complete_body_requires_an_exact_signed_length() {
        assert!(step::complete_length(Some(6), 6));
        assert!(!step::complete_length(Some(6), 5));
        assert!(!step::complete_length(Some(6), 7));
        assert!(!step::complete_length(Some(-1), usize::MAX));
        assert!(!step::complete_length(None, 0));
    }

    #[test]
    fn register_size_counts_the_prefix_and_rejects_unrepresentable_totals() {
        use registers_w44_step::extended_size;

        assert_eq!(extended_size(4095, 1), Some(4096));
        assert_eq!(extended_size(usize::MAX, 1), None);
        if let Ok(limit) = usize::try_from(i64::MAX) {
            assert_eq!(extended_size(limit - 1, 1), Some(i64::MAX));
            assert_eq!(extended_size(limit, 1), None);
        }
    }

    #[tokio::test]
    async fn a_single_chunk_gives_up_its_buffer_only_after_the_body_ends() {
        let body = vec![37u8; 257];
        let address = body.as_ptr() as usize;
        let record = whole_record(ByteStream::from(body), valid_size).await.unwrap();
        assert_eq!(record.as_ptr() as usize, address);
        assert_eq!(record, [37; 257]);
        let shared = bytes::Bytes::from_static(b"record");
        assert_eq!(whole_record(ByteStream::from(shared.clone()), valid_size).await.unwrap(), shared.as_ref());
    }

    #[tokio::test]
    async fn split_chunks_keep_the_first_bytes_and_count_the_whole_prefix() {
        use aws_sdk_s3::primitives::Length;

        let stream = || ByteStream::read_from()
            .path(concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml"))
            .length(Length::Exact(31))
            .buffer_size(5)
            .build();
        let record = whole_record(stream().await.unwrap(), valid_size).await.unwrap();
        assert_eq!(record, &include_bytes!("../Cargo.toml")[..31]);
        let small = |length: Option<i64>| matches!(length, Some(1..=30));
        assert_eq!(whole_record(stream().await.unwrap(), small).await.unwrap_err().code, rtdb_unit_contract::error::REMOTE);
    }

    #[tokio::test]
    async fn a_record_that_goes_on_past_the_limit_is_refused() {
        let limit = usize::try_from(MAX_RECORD_BYTES).unwrap();
        assert_eq!(whole_record(ByteStream::from(vec![7; limit]), valid_size).await.unwrap().len(), limit);
        assert_eq!(whole_record(ByteStream::from(vec![7; limit + 1]), valid_size).await.unwrap_err().code, rtdb_unit_contract::error::REMOTE);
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
        assert_eq!(outage.code, rtdb_unit_contract::error::REMOTE);
        assert_ne!(outage.retry(), Retry::Never);
    }

    #[test]
    fn a_no_such_key_body_cannot_override_the_http_status() {
        for (status, code) in [(403, rtdb_unit_contract::error::PERMISSION_DENIED), (503, rtdb_unit_contract::error::REMOTE)] {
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
            let registers = RegisterReader::new(
                aws_sdk_s3::Client::from_conf(config), "fixture-bucket".into(), "000011112222".into(), rtdb_effects::system::monotonic(),
            );
            let read = registers.read("record", valid_size).await;
            if status == 200 {
                assert_eq!(read.unwrap().unwrap(), b"record");
            } else {
                assert_eq!(read.unwrap_err().code, rtdb_unit_contract::error::REMOTE);
            }
        }
    }
}
