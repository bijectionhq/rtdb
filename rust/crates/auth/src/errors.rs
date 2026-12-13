//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{Code, FaultKind, ForbiddenKind, IncorrectKind, InterruptedKind, Kind, UnsupportedKind, LimitKind, UnavailableKind};

pub const CANCELLED: Code = Code::new(
    "rtdb.auth/cancelled",
    Kind::Interrupted(InterruptedKind::Cancelled),
);
pub const CAPABILITY: Code = Code::new(
    "rtdb.auth/capability",
    Kind::Forbidden(ForbiddenKind::PermissionDenied),
);
pub const CAPABILITY_TARGET: Code = Code::new(
    "rtdb.auth/capability-target",
    Kind::Forbidden(ForbiddenKind::PermissionDenied),
);
pub const CLIENT_CREDENTIALS_UNSUPPORTED: Code = Code::new(
    "rtdb.auth/client-credentials-unsupported",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const DATABASE_NOT_GRANTED: Code = Code::new(
    "rtdb.auth/database-not-granted",
    Kind::Forbidden(ForbiddenKind::PermissionDenied),
);
pub const DEVICE_AUTH_UNSUPPORTED: Code = Code::new(
    "rtdb.auth/device-auth-unsupported",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const FAILED: Code = Code::new(
    "rtdb.auth/failed",
    Kind::Forbidden(ForbiddenKind::AuthenticationFailed),
);
pub const HTTP: Code = Code::new(
    "rtdb.auth/http",
    Kind::Unavailable(UnavailableKind::Unavailable),
);
pub const INVALID_REMOTE_ADDRESS: Code = Code::new(
    "rtdb.auth/invalid-remote-address",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_RESPONSE: Code = Code::new(
    "rtdb.auth/invalid-response",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const ISSUER_CA: Code = Code::new(
    "rtdb.auth/issuer-ca",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const NO_MATCHING_RULE: Code = Code::new(
    "rtdb.auth/no-matching-rule",
    Kind::Forbidden(ForbiddenKind::NoMatchingRule),
);
pub const NOT_AUTHORIZED: Code = Code::new(
    "rtdb.auth/not-authorized",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const OIDC_CONFIGURATION: Code = Code::new(
    "rtdb.auth/oidc-configuration",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const OIDC_DISCOVERY: Code = Code::new(
    "rtdb.auth/oidc-discovery",
    Kind::Unavailable(UnavailableKind::Unavailable),
);
pub const OIDC_SUBJECT: Code = Code::new(
    "rtdb.auth/oidc-subject",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const PASSWORD_ADMISSION: Code = Code::new(
    "rtdb.auth/password-admission",
    Kind::Fault(FaultKind::Internal),
);
pub const PASSWORD_HASH: Code = Code::new(
    "rtdb.auth/password-hash",
    Kind::Fault(FaultKind::Internal),
);
pub const PASSWORD_MEMORY: Code = Code::new(
    "rtdb.auth/password-memory",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const PRINCIPAL_ALLOCATION: Code = Code::new(
    "rtdb.auth/principal-allocation",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const READ_ONLY_GRANT: Code = Code::new(
    "rtdb.auth/read-only-grant",
    Kind::Forbidden(ForbiddenKind::PermissionDenied),
);
pub const REFRESH_FAILED: Code = Code::new(
    "rtdb.auth/refresh-failed",
    Kind::Forbidden(ForbiddenKind::PermissionDenied),
);
pub const RESPONSE_TOO_LARGE: Code = Code::new(
    "rtdb.auth/response-too-large",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Configuration)),
);
pub(crate) const RESTRICTED_READ_PROJECTION: Code = Code::new(
    "rtdb.auth/restricted-read-projection",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const USER_ALLOCATION: Code = Code::new(
    "rtdb.auth/user-allocation",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const USER_NAME: Code = Code::new(
    "rtdb.auth/user-name",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const ROLE_MEMBERSHIP_NON_PRIMARY: Code = Code::new(
    "rtdb.resolve/role-membership-non-primary",
    Kind::Incorrect(IncorrectKind::Invalid),
);
