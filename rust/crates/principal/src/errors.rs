//! The codes a principal raises, each bound to its kind at declaration.

use rtdb_value::error::{Code, ForbiddenKind, IncorrectKind, Kind, UnsupportedKind};

pub const CAPABILITY_TARGET: Code = Code::new(
    "rtdb.auth/capability-target",
    Kind::Forbidden(ForbiddenKind::PermissionDenied),
);
pub const DATABASE_NOT_GRANTED: Code = Code::new(
    "rtdb.auth/database-not-granted",
    Kind::Forbidden(ForbiddenKind::PermissionDenied),
);
pub const NO_MATCHING_RULE: Code = Code::new(
    "rtdb.auth/no-matching-rule",
    Kind::Forbidden(ForbiddenKind::NoMatchingRule),
);
pub const NO_STABLE_ACTOR: Code = Code::new(
    "rtdb.auth/no-stable-actor",
    Kind::Forbidden(ForbiddenKind::NoStableActor),
);
pub const OIDC_SUBJECT: Code = Code::new(
    "rtdb.auth/oidc-subject",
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
pub const RESTRICTED_READ_PROJECTION: Code = Code::new(
    "rtdb.auth/restricted-read-projection",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const USER_NAME: Code = Code::new(
    "rtdb.auth/user-name",
    Kind::Incorrect(IncorrectKind::Invalid),
);
