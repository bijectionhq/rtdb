use rtdb_value::error::{Code, ForbiddenKind, IncorrectKind, Kind};

pub const CLIENT_DOMAIN: Code = Code::new(
    "rtdb.identity/client-domain",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_CERTIFICATE: Code = Code::new(
    "rtdb.identity/invalid-certificate",
    Kind::Forbidden(ForbiddenKind::PermissionDenied),
);
