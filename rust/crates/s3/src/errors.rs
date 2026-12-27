//! The error codes this crate raises, each bound to its kind where it is declared.

use rtdb_value::error::{Code, FaultKind, IncorrectKind, Kind, UnavailableKind};

/// A domain key's KMS call failed.
pub const DOMAIN_KEY: Code = Code::new("rtdb.crypt/domain-key", Kind::Unavailable(UnavailableKind::Unavailable));
/// KMS answered a domain key call without the field the call requires.
pub const DOMAIN_KEY_ANSWER: Code = Code::new("rtdb.s3/domain-key-answer", Kind::Fault(FaultKind::Internal));
/// A key bucket's S3 call failed.
pub const KEY_BUCKET: Code = Code::new("rtdb.crypt/key-bucket", Kind::Unavailable(UnavailableKind::Unavailable));
/// S3 answered a key bucket call without the field the call requires.
pub const KEY_BUCKET_ANSWER: Code = Code::new("rtdb.s3/key-bucket-answer", Kind::Fault(FaultKind::Internal));
/// A recovery witness DynamoDB call failed or its outcome is unknown.
pub const WITNESS: Code = Code::new("rtdb.s3/witness", Kind::Unavailable(UnavailableKind::Unavailable));
/// DynamoDB answered a recovery witness read with an item the witness never writes.
pub const WITNESS_ANSWER: Code = Code::new("rtdb.s3/witness-answer", Kind::Fault(FaultKind::Internal));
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
