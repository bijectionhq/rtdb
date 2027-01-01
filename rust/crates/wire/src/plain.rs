//! The shared status code and the answer of a codec in a process without gRPC.

#[cfg(not(feature = "grpc"))]
use {crate::error_codec, bytes::Bytes, rtdb_value::error::Anomaly, std::{fmt, sync::Arc}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod plain_step;
pub use plain_step::Code;

impl Code {
    /// The code of `number`, or `Unknown` for a number that no code has.
    pub const fn from_i32(number: i32) -> Self { plain_step::code_of(number) }
}

#[cfg(not(feature = "grpc"))]
#[derive(Clone, Debug)]
pub struct Status {
    code: Code,
    details: Bytes,
    source: StatusSource,
}

#[cfg(not(feature = "grpc"))]
#[derive(Clone, Debug)]
enum StatusSource {
    Text(String),
    Refusal(Arc<Anomaly>),
}

#[cfg(not(feature = "grpc"))]
impl Status {
    pub fn new(code: Code, message: impl Into<String>) -> Self { Self::with_details(code, message, Bytes::new()) }

    pub fn with_details(code: Code, message: impl Into<String>, details: Bytes) -> Self {
        Self { code, details, source: StatusSource::Text(message.into()) }
    }

    pub fn cancelled(message: impl Into<String>) -> Self { Self::new(Code::Cancelled, message) }
    pub fn data_loss(message: impl Into<String>) -> Self { Self::new(Code::DataLoss, message) }
    pub fn internal(message: impl Into<String>) -> Self { Self::new(Code::Internal, message) }
    pub fn invalid_argument(message: impl Into<String>) -> Self { Self::new(Code::InvalidArgument, message) }
    pub fn unavailable(message: impl Into<String>) -> Self { Self::new(Code::Unavailable, message) }
    pub fn unimplemented(message: impl Into<String>) -> Self { Self::new(Code::Unimplemented, message) }

    pub fn code(&self) -> Code { self.code }
    pub fn message(&self) -> &str {
        match &self.source {
            StatusSource::Text(text) => text,
            StatusSource::Refusal(error) => error_codec::message(error),
        }
    }
    pub fn details(&self) -> &[u8] { &self.details }
}

#[cfg(not(feature = "grpc"))]
impl fmt::Display for Status {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.write_str(self.message()) }
}

#[cfg(not(feature = "grpc"))]
impl std::error::Error for Status {}

/// The status of `error`, with the code and the text that gRPC sends for it.
#[cfg(not(feature = "grpc"))]
pub fn anomaly(error: Anomaly) -> Status {
    let code = Code::from_i32(error_codec::table::grpc_code_number(&error.kind, error.code.detail));
    Status { code, details: Bytes::new(), source: StatusSource::Refusal(Arc::new(error)) }
}

/// The status of `error` that also carries `details`, the encoded refusal of the protocol that answers it.
#[cfg(not(feature = "grpc"))]
pub fn anomaly_with_details(error: Anomaly, details: Bytes) -> Status { Status { details, ..anomaly(error) } }

/// The error that `status` was made of, if it was made of one.
#[cfg(not(feature = "grpc"))]
pub fn decode_status_anomaly(status: &Status) -> Option<Anomaly> {
    match &status.source {
        StatusSource::Text(_) => None,
        StatusSource::Refusal(error) => Some(Anomaly::clone(error)),
    }
}

#[cfg(all(test, not(feature = "grpc")))]
#[test]
fn local_status_clones_share_the_refusal_and_borrow_its_diagnostic_text() {
    let error = Anomaly::erased(vec![7; 64]);
    let address = error.message.as_ref().unwrap().as_ptr();
    let status = anomaly_with_details(error, Bytes::from_static(b"details"));
    let copy = status.clone();
    assert_eq!(copy.message().as_ptr(), address);
    assert_eq!(copy.details(), b"details");
    let mut decoded = decode_status_anomaly(&copy).unwrap();
    assert_eq!(copy.to_string(), error_codec::encode_anomaly(&decoded).message);
    decoded.message = None;
    let expected = decoded.diagnostic_code().to_owned();
    assert_eq!(anomaly(decoded).message(), expected.as_str());
    let plain = Status::internal("foreign");
    assert_eq!(plain.message(), "foreign");
    assert!(decode_status_anomaly(&plain).is_none());
}
