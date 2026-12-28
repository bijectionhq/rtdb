//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{Code, ForbiddenKind, Kind, UnavailableKind, public};

pub const WORKLOAD_GRANT: Code = Code::new(
    "rtdb.auth/workload-grant",
    Kind::Forbidden(ForbiddenKind::PermissionDenied),
);
pub const GRANT_ROOT_CHANGE: Code = Code::new(
    "rtdb.cell/grant-root-change",
    Kind::Forbidden(ForbiddenKind::PermissionDenied),
);
pub const ROOT_ROTATION_STALE: Code = public::GRANT_ROOT_ROTATION_STALE.named("rtdb.trust/root-rotation-stale");
pub const ROOT_ROTATION_SIGNATURES: Code = public::GRANT_ROOT_ROTATION_NOT_AUTHORIZED.named("rtdb.trust/root-rotation-signatures");
pub const SIGNATURE: Code = Code::new(
    "rtdb.identity/signature",
    Kind::Forbidden(ForbiddenKind::PermissionDenied),
);
pub const GRANT_ROOTS: Code = Code::new(
    "rtdb.multi/grant-roots",
    Kind::Unavailable(UnavailableKind::Unavailable),
);
/// The node's configured access policy differs from the cell's recorded revision: definite, never retried.
pub const CONFIGURATION_DRIFT: Code = public::CONFIGURATION_DRIFT.named("rtdb.authz/configuration-drift");
pub const OPERATOR_DENIED: Code = Code::new(
    "rtdb.auth/access-denied",
    Kind::Forbidden(ForbiddenKind::PermissionDenied),
);

#[cfg(test)]
mod tests {
    use rtdb_value::error::public;
    use rtdb_value::error::{ForbiddenKind, Kind, Retry, UnavailableKind};

    #[test]
    fn configuration_drift_is_its_own_definite_kind_beside_unavailable_grant_roots() {
        assert_eq!(super::CONFIGURATION_DRIFT, public::CONFIGURATION_DRIFT.code(),
            "the drift refusal's native code is what crosses a process");
        assert_eq!(super::CONFIGURATION_DRIFT.kind.retry(), Retry::Never);
        assert_eq!(super::GRANT_ROOTS.kind, Kind::Unavailable(UnavailableKind::Unavailable));
        assert_ne!(super::CONFIGURATION_DRIFT.kind, super::GRANT_ROOTS.kind);
    }
}
