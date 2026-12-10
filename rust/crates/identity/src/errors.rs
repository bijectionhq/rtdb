//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{Code, FaultKind, ForbiddenKind, IncorrectKind, Kind, UnavailableKind};

pub const ACCOUNT_ID: Code = Code::new(
    "rtdb.identity/account-id",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const MEMBER_ACCOUNT_PAGE_SIZE: Code = Code::new(
    "rtdb.identity/member-account-page-size",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const MEMBER_ACCOUNT_RECORD: Code = Code::new(
    "rtdb.identity/member-account-record",
    Kind::Fault(FaultKind::Internal),
);
pub const ACK_LOST: Code = Code::new(
    "rtdb.identity/ack-lost",
    Kind::Unavailable(UnavailableKind::Unavailable),
);
pub const CLIENT_DOMAIN: Code = Code::new(
    "rtdb.identity/client-domain",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_CERTIFICATE: Code = Code::new(
    "rtdb.identity/invalid-certificate",
    Kind::Forbidden(ForbiddenKind::PermissionDenied),
);
pub const ISSUANCE_REFUSED: Code = Code::new(
    "rtdb.identity/issuance-refused",
    Kind::Forbidden(ForbiddenKind::PermissionDenied),
);
pub const KEY: Code = Code::new(
    "rtdb.identity/key",
    Kind::Fault(FaultKind::Internal),
);
pub const KEY_ALGORITHM: Code = Code::new(
    "rtdb.identity/key-algorithm",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const LOCAL_CA: Code = Code::new(
    "rtdb.identity/local-ca",
    Kind::Fault(FaultKind::Internal),
);
pub const SIGN: Code = Code::new(
    "rtdb.identity/sign",
    Kind::Fault(FaultKind::Internal),
);
pub const TLS: Code = Code::new(
    "rtdb.identity/tls",
    Kind::Fault(FaultKind::Internal),
);
