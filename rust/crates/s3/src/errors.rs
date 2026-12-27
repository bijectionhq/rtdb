//! The error codes this crate raises, each bound to its kind where it is declared.

use rtdb_value::error::{Code, Kind, UnavailableKind};

/// The bound AWS credential provider failed.
pub const AWS_CREDENTIALS: Code = Code::new(
    "rtdb.cloud-identity/aws-credentials",
    Kind::Unavailable(UnavailableKind::Unavailable),
);
