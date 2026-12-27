//! The error codes this crate raises, each bound to its kind where it is declared.

use rtdb_value::error::{Code, IncorrectKind, Kind, UnavailableKind};

/// The bound AWS credential provider failed.
pub const AWS_CREDENTIALS: Code = Code::new(
    "rtdb.cloud-identity/aws-credentials",
    Kind::Unavailable(UnavailableKind::Unavailable),
);
/// A token file does not decode, or holds no live credential.
pub const TOKEN_FILE: Code = Code::new(
    "rtdb.cloud-identity/token-file",
    Kind::Incorrect(IncorrectKind::Invalid),
);
/// A token file cannot be read.
pub const TOKEN_FILE_UNREADABLE: Code = Code::new(
    "rtdb.cloud-identity/token-file-unreadable",
    Kind::Unavailable(UnavailableKind::Unavailable),
);
