//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{Code, FaultKind, ForbiddenKind, Kind, UnavailableKind};

pub const WORKLOAD_GRANT: Code = Code::new(
    "rtdb.auth/workload-grant",
    Kind::Forbidden(ForbiddenKind::PermissionDenied),
);
pub const GRANT_ROOT_CHANGE: Code = Code::new(
    "rtdb.cell/grant-root-change",
    Kind::Forbidden(ForbiddenKind::PermissionDenied),
);
pub const ROOT_ROTATION_STALE: Code = Code::new(
    "rtdb.trust/root-rotation-stale",
    Kind::Conflict(rtdb_value::error::ConflictKind::GrantRootRotationStale),
);
pub const ROOT_ROTATION_SIGNATURES: Code = Code::new(
    "rtdb.trust/root-rotation-signatures",
    Kind::Forbidden(ForbiddenKind::GrantRootRotationNotAuthorized),
);
pub const SIGN: Code = Code::new(
    "rtdb.identity/sign",
    Kind::Fault(FaultKind::Internal),
);
pub const SIGNATURE: Code = Code::new(
    "rtdb.identity/signature",
    Kind::Forbidden(ForbiddenKind::PermissionDenied),
);
pub const GRANT_ROOTS: Code = Code::new(
    "rtdb.multi/grant-roots",
    Kind::Unavailable(UnavailableKind::Unavailable),
);
pub const OPERATOR_DENIED: Code = Code::new(
    "rtdb.auth/access-denied",
    Kind::Forbidden(ForbiddenKind::PermissionDenied),
);
