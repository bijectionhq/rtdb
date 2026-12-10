//! Exhaustive gRPC / `rtdb-error-bin` error renderer (Pass N §3.2 & DEVIATIONS Amendment 9).
//!
//! Delegates all `rtdb.error.v1.Error` wire encoding to `rtdb-wire::error_codec` (one construction point).

use prost::Message;
use rtdb_value::error::{
    Anomaly, BusyKind, FaultKind, ForbiddenKind, InterruptedKind, Kind, UnsupportedKind, RouteRefusal,
};
use rtdb_wire::error::v1::Error;
use rtdb_wire::error_codec;
use tonic::{Code, Status, metadata::MetadataValue};

pub fn incorrect(message: &str) -> Status {
    anomaly(Anomaly::from_code(
        crate::errors::INVALID_REQUEST,
        message,
    ))
}

pub fn unsupported(feature: &str) -> Status {
    let mut detail = detail(Anomaly::from_code(
        crate::errors::UNSUPPORTED,
        "Feature is unavailable",
    ));
    detail.feature = Some(feature.to_owned());
    as_status(&Kind::Unsupported(UnsupportedKind::Unsupported), detail)
}

pub fn unavailable(message: &str) -> Status {
    anomaly(Anomaly::from_code(
        crate::errors::UNAVAILABLE,
        message,
    ))
}

pub fn grpc_code(kind: &Kind) -> Code {
    match kind {
        Kind::Incorrect(_) => Code::InvalidArgument,
        Kind::Unsupported(_) => Code::Unimplemented,
        // A moved database is not in the addressed pool; the rtdb-error-bin detail names the pool that holds it.
        Kind::NotFound(_) | Kind::Route(RouteRefusal::Gone | RouteRefusal::Moved { .. }) => Code::NotFound,
        Kind::Forbidden(ForbiddenKind::AuthenticationFailed | ForbiddenKind::NoMatchingRule) => {
            Code::Unauthenticated
        }
        Kind::Forbidden(
            ForbiddenKind::PermissionDenied
            | ForbiddenKind::OutOfScope
            | ForbiddenKind::LedgerClass
            | ForbiddenKind::NotOwner
            | ForbiddenKind::GrantRootRotationNotAuthorized
            | ForbiddenKind::ProtectedRowUnreadable,
        ) => Code::PermissionDenied,
        Kind::Conflict(_) => Code::Aborted,
        Kind::Busy(_) => Code::ResourceExhausted,
        Kind::Unavailable(_)
        | Kind::Route(
            RouteRefusal::NotHere { .. } | RouteRefusal::WriterClosing | RouteRefusal::NoWriter,
        ) => Code::Unavailable,
        Kind::Interrupted(InterruptedKind::Cancelled | InterruptedKind::Equivocated) => Code::Cancelled,
        Kind::Interrupted(InterruptedKind::DeadlineExceeded) => Code::DeadlineExceeded,
        Kind::Interrupted(InterruptedKind::CompletionUnknown) => Code::Unknown,
        Kind::Fault(_) => Code::Internal,
    }
}

fn as_status(kind: &Kind, detail: Error) -> Status {
    let status = Status::new(grpc_code(kind), &detail.message);
    with_error_detail(status, detail)
}

fn with_error_detail(mut status: Status, detail: Error) -> Status {
    status.metadata_mut().insert_bin(
        "rtdb-error-bin",
        MetadataValue::from_bytes(&detail.encode_to_vec()),
    );
    status
}

pub fn anomaly(native: Anomaly) -> Status {
    let kind = native.kind.clone();
    as_status(&kind, detail(native))
}

/// Decodes the typed `Anomaly` from `rtdb-error-bin` on a gRPC `Status`, if present.
pub fn decode_status_anomaly(status: &Status) -> Option<Anomaly> {
    status
        .metadata()
        .get_bin("rtdb-error-bin")
        .and_then(|value| value.to_bytes().ok())
        .and_then(|bytes| error_codec::decode_error_bytes(&bytes).ok())
}

pub fn detail(native: Anomaly) -> Error {
    error_codec::encode_anomaly(&native)
}

pub fn cursor_expired() -> Status {
    anomaly(Anomaly::from_code(rtdb_session::errors::CURSOR_EXPIRED, "Resume from a fresh query"))
}

pub fn map_read_status(status: Status) -> Status {
    if status.code() != Code::Unauthenticated {
        return map_status(status);
    }
    if status.metadata().get_bin("rtdb-error-bin").is_some() {
        return status;
    }
    let detail = error_codec::encode_code(
        crate::errors::UNAUTHENTICATED,
        status.message(),
    );
    with_error_detail(status, detail)
}

pub fn map_status(status: Status) -> Status {
    if status.metadata().get_bin("rtdb-error-bin").is_some() {
        return status;
    }
    let code = match status.code() {
        Code::InvalidArgument | Code::OutOfRange => crate::errors::STATUS_INCORRECT,
        Code::Unimplemented => crate::errors::UNSUPPORTED,
        Code::NotFound => crate::errors::STATUS_NOT_FOUND,
        Code::Unauthenticated => crate::errors::STATUS_UNAUTHENTICATED,
        Code::PermissionDenied => crate::errors::STATUS_FORBIDDEN,
        Code::Aborted | Code::AlreadyExists => crate::errors::STATUS_CONFLICT,
        Code::ResourceExhausted => crate::errors::STATUS_BUSY,
        Code::Unavailable => crate::errors::UNAVAILABLE,
        Code::DeadlineExceeded => crate::errors::STATUS_DEADLINE_EXCEEDED,
        Code::Cancelled => crate::errors::STATUS_CANCELLED,
        Code::Unknown => crate::errors::STATUS_COMPLETION_UNKNOWN,
        _ => crate::errors::STATUS_FAULT,
    };
    let kind = code.kind.clone();
    let native = Anomaly::from_code(code, status.message().to_owned());
    let mut mapped = as_status(&kind, detail(native));
    for key in ["set-cookie", "authorization"] {
        if let Some(value) = status.metadata().get(key) {
            mapped.metadata_mut().insert(key, value.clone());
        }
    }
    mapped
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use rtdb_value::error::Code as ErrorCode;
    use rtdb_wire::error::v1::OutcomeEffect as WireEffect;

    #[test]
    fn interrupted_leaves_map_to_three_distinct_grpc_codes_and_effects() {
        for (leaf, grpc, effect) in [
            (
                InterruptedKind::Cancelled,
                Code::Cancelled,
                WireEffect::NotApplied,
            ),
            (
                InterruptedKind::DeadlineExceeded,
                Code::DeadlineExceeded,
                WireEffect::NotApplied,
            ),
            (
                InterruptedKind::CompletionUnknown,
                Code::Unknown,
                WireEffect::MayHaveApplied,
            ),
        ] {
            let status = anomaly(Anomaly::from_code(
                ErrorCode::new("rtdb.session/interrupted", Kind::Interrupted(leaf)),
                "interrupted",
            ));
            assert_eq!(status.code(), grpc);
            let bytes = status
                .metadata()
                .get_bin("rtdb-error-bin")
                .unwrap()
                .to_bytes()
                .unwrap();
            let decoded = Error::decode(bytes).unwrap();
            let diag = decoded.diagnostics.unwrap();
            assert_eq!(diag.effect, effect as i32);
            assert!(diag.retry_after.is_none());
        }
    }

    #[test]
    fn retry_after_is_present_only_when_diagnosed_with_no_fabricated_default() {
        let undiagnosed = detail(Anomaly::from_code(
            ErrorCode::new("rtdb/erased-since-basis", Kind::Busy(BusyKind::Busy)),
            "Rewrite pending",
        ));
        assert!(undiagnosed.diagnostics.as_ref().unwrap().retry_after.is_none());

        let diagnosed = detail(
            Anomaly::from_code(ErrorCode::new("rtdb/window-pending", Kind::Busy(BusyKind::Busy)), "Not open yet")
                .with_retry_after(Duration::from_millis(42)),
        );
        let delay = diagnosed
            .diagnostics
            .as_ref()
            .unwrap()
            .retry_after
            .as_ref()
            .unwrap();
        assert_eq!((delay.seconds, delay.nanos), (0, 42_000_000));
    }

    #[test]
    fn every_anomaly_travels_as_its_kind_without_allowlist_and_pre_exchange_status_carries_rtdb_error_bin()
    {
        let custom = anomaly(Anomaly::from_code(
            ErrorCode::new("rtdb.custom/any-code", Kind::Fault(FaultKind::Internal)),
            "detail",
        ));
        assert_eq!(custom.code(), Code::Internal);
        let decoded = Error::decode(
            custom
                .metadata()
                .get_bin("rtdb-error-bin")
                .unwrap()
                .to_bytes()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(decoded.kind, rtdb_wire::error::v1::ErrorKind::FaultInternal as i32, "the kind is the identity on the wire");
        assert_eq!(decoded.message, "detail");
        assert_eq!(
            decoded.diagnostics.unwrap().effect,
            WireEffect::MayHaveApplied as i32
        );

        let mapped = map_status(Status::resource_exhausted("busy"));
        let decoded = Error::decode(
            mapped
                .metadata()
                .get_bin("rtdb-error-bin")
                .unwrap()
                .to_bytes()
                .unwrap(),
        )
        .unwrap();
        assert!(decoded.diagnostics.unwrap().retry_after.is_none());
    }
}
