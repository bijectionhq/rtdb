//! The answer of a codec in a process without gRPC.

use std::fmt;

use bytes::Bytes;
use rtdb_value::error::Anomaly;

use crate::error_codec;

/// The codes of gRPC, by their numbers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Code {
    Ok = 0,
    Cancelled = 1,
    Unknown = 2,
    InvalidArgument = 3,
    DeadlineExceeded = 4,
    NotFound = 5,
    AlreadyExists = 6,
    PermissionDenied = 7,
    ResourceExhausted = 8,
    FailedPrecondition = 9,
    Aborted = 10,
    OutOfRange = 11,
    Unimplemented = 12,
    Internal = 13,
    Unavailable = 14,
    DataLoss = 15,
    Unauthenticated = 16,
}

impl Code {
    /// The code of `number`, or `Unknown` for a number that no code has.
    pub const fn from_i32(number: i32) -> Self {
        match number {
            0 => Self::Ok,
            1 => Self::Cancelled,
            3 => Self::InvalidArgument,
            4 => Self::DeadlineExceeded,
            5 => Self::NotFound,
            6 => Self::AlreadyExists,
            7 => Self::PermissionDenied,
            8 => Self::ResourceExhausted,
            9 => Self::FailedPrecondition,
            10 => Self::Aborted,
            11 => Self::OutOfRange,
            12 => Self::Unimplemented,
            13 => Self::Internal,
            14 => Self::Unavailable,
            15 => Self::DataLoss,
            16 => Self::Unauthenticated,
            _ => Self::Unknown,
        }
    }
}

#[derive(Clone, Debug)]
pub struct Status {
    code: Code,
    message: String,
    details: Bytes,
    error: Option<Box<Anomaly>>,
}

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

impl fmt::Display for Status {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.write_str(&self.message) }
}

impl std::error::Error for Status {}

/// The status of `error`, with the code and the text that gRPC sends for it.
pub fn anomaly(error: Anomaly) -> Status {
    let code = Code::from_i32(error_codec::table::grpc_code_number(&error.kind));
    let message = error_codec::encode_anomaly(&error).message;
    Status { code, message, details: Bytes::new(), error: Some(Box::new(error)) }
}

/// The status of `error` that also carries `details`, the encoded refusal of the protocol that answers it.
pub fn anomaly_with_details(error: Anomaly, details: Bytes) -> Status { Status { details, ..anomaly(error) } }

/// The error that `status` was made of, if it was made of one.
pub fn decode_status_anomaly(status: &Status) -> Option<Anomaly> { status.error.as_deref().cloned() }
