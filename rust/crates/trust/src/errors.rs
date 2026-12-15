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
/// A relayed fresh-audience copy publication carries no consent, from the key its chain names, to that exact publication.
pub const COPY_PUBLICATION: Code = Code::new(
    "rtdb.trust/copy-publication",
    Kind::Forbidden(ForbiddenKind::PermissionDenied),
);
pub const GRANT_ROOTS: Code = Code::new(
    "rtdb.multi/grant-roots",
    Kind::Unavailable(UnavailableKind::Unavailable),
);
/// The node's configured access policy differs from the cell's recorded revision: definite, never retried.
pub const CONFIGURATION_DRIFT: Code = Code::new(
    "rtdb.authz/configuration-drift",
    Kind::Forbidden(rtdb_value::error::ForbiddenKind::ConfigurationDrift),
);
pub const OPERATOR_DENIED: Code = Code::new(
    "rtdb.auth/access-denied",
    Kind::Forbidden(ForbiddenKind::PermissionDenied),
);

#[cfg(test)]
mod tests {
    use rtdb_value::error::{ForbiddenKind, Kind, Retry, UnavailableKind};

    #[test]
    fn configuration_drift_is_its_own_definite_kind_beside_unavailable_grant_roots() {
        assert_eq!(super::CONFIGURATION_DRIFT, Kind::Forbidden(ForbiddenKind::ConfigurationDrift).code(),
            "the drift refusal's native code is what crosses a process");
        assert_eq!(super::CONFIGURATION_DRIFT.kind.retry(), Retry::Never);
        assert_eq!(super::GRANT_ROOTS.kind, Kind::Unavailable(UnavailableKind::Unavailable));
        assert_ne!(super::CONFIGURATION_DRIFT.kind, super::GRANT_ROOTS.kind);
    }
}
