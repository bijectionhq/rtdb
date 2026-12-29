//! The shared status code and the answer of a codec in a process without gRPC.

#[cfg(not(feature = "grpc"))]
use {crate::error_codec, bytes::Bytes, rtdb_value::error::Anomaly, std::fmt};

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
    message: String,
    details: Bytes,
    error: Option<Box<Anomaly>>,
}

#[cfg(not(feature = "grpc"))]
impl Status {
    pub fn new(code: Code, message: impl Into<String>) -> Self { Self::with_details(code, message, Bytes::new()) }

    pub fn with_details(code: Code, message: impl Into<String>, details: Bytes) -> Self {
        Self { code, message: message.into(), details, error: None }
    }

    pub fn cancelled(message: impl Into<String>) -> Self { Self::new(Code::Cancelled, message) }
    pub fn data_loss(message: impl Into<String>) -> Self { Self::new(Code::DataLoss, message) }
    pub fn internal(message: impl Into<String>) -> Self { Self::new(Code::Internal, message) }
    pub fn invalid_argument(message: impl Into<String>) -> Self { Self::new(Code::InvalidArgument, message) }
    pub fn unavailable(message: impl Into<String>) -> Self { Self::new(Code::Unavailable, message) }
    pub fn unimplemented(message: impl Into<String>) -> Self { Self::new(Code::Unimplemented, message) }

    pub fn code(&self) -> Code { self.code }
    pub fn message(&self) -> &str { &self.message }
    pub fn details(&self) -> &[u8] { &self.details }
}

#[cfg(not(feature = "grpc"))]
impl fmt::Display for Status {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.write_str(&self.message) }
}

#[cfg(not(feature = "grpc"))]
impl std::error::Error for Status {}

/// The status of `error`, with the code and the text that gRPC sends for it.
#[cfg(not(feature = "grpc"))]
pub fn anomaly(error: Anomaly) -> Status {
    let code = Code::from_i32(error_codec::table::grpc_code_number(&error.kind, error.code.detail));
    let message = error_codec::encode_anomaly(&error).message;
    Status { code, message, details: Bytes::new(), error: Some(Box::new(error)) }
}

/// The status of `error` that also carries `details`, the encoded refusal of the protocol that answers it.
#[cfg(not(feature = "grpc"))]
pub fn anomaly_with_details(error: Anomaly, details: Bytes) -> Status { Status { details, ..anomaly(error) } }

/// The error that `status` was made of, if it was made of one.
#[cfg(not(feature = "grpc"))]
pub fn decode_status_anomaly(status: &Status) -> Option<Anomaly> { status.error.as_deref().cloned() }
