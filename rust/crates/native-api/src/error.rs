//! Exhaustive gRPC / `rtdb-error-bin` error renderer (Pass N §3.2 & DEVIATIONS Amendment 9).
//!
//! Delegates all `rtdb.error.v1.Error` wire encoding to `rtdb-wire::error_codec` (one construction point).

use prost::Message;
use rtdb_value::error::{
    Anomaly, AnomalyCategory as Native, BusyKind, ConflictKind, FaultKind, ForbiddenKind,
    IncorrectKind, InterruptedKind, Kind, NotFoundKind, RouteRefusal, UnavailableKind,
};
use rtdb_wire::error::v1::{Error, ErrorKind};
use rtdb_wire::error_codec;
use tonic::{Code, Status, metadata::MetadataValue};

pub fn incorrect(message: &str) -> Status {
    anomaly(Anomaly::from_code(
        rtdb_value::error::Code::new(
            "rtdb.native/invalid-request",
            Kind::Incorrect(IncorrectKind::Invalid),
        ),
        message,
    ))
}

pub fn unsupported(feature: &str) -> Status {
    let mut detail = detail(Anomaly::from_code(
        rtdb_value::error::Code::new("rtdb.native/unsupported", Kind::Unsupported),
        "Feature is unavailable",
    ));
    detail.feature = Some(feature.to_owned());
    as_status(&Kind::Unsupported, detail)
}

pub fn not_found(code: &str, message: &str) -> Status {
    anomaly(Anomaly::new(Native::NotFound, code, message))
}

pub fn unavailable(message: &str) -> Status {
    anomaly(Anomaly::from_code(
        rtdb_value::error::Code::new(
            "rtdb.native/unavailable",
            Kind::Unavailable(UnavailableKind::Unavailable),
        ),
        message,
    ))
}

pub fn grpc_code(kind: &Kind) -> Code {
    match kind {
        Kind::Incorrect(_) => Code::InvalidArgument,
        Kind::Unsupported => Code::Unimplemented,
        Kind::NotFound(_) | Kind::Route(RouteRefusal::Gone { .. }) => Code::NotFound,
        Kind::Forbidden(ForbiddenKind::AuthenticationFailed | ForbiddenKind::NoMatchingRule) => {
            Code::Unauthenticated
        }
        Kind::Forbidden(ForbiddenKind::PermissionDenied) => Code::PermissionDenied,
        Kind::Conflict(_) => Code::Aborted,
        Kind::Busy(_) => Code::ResourceExhausted,
        Kind::Unavailable(_)
        | Kind::Route(
            RouteRefusal::NotHere { .. } | RouteRefusal::WriterClosing | RouteRefusal::NoWriter,
        ) => Code::Unavailable,
        Kind::Interrupted(InterruptedKind::Cancelled) => Code::Cancelled,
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
    let kind = native.typed_kind().clone();
    as_status(&kind, detail(native))
}

/// Whether `status` carries a file gone from under a read, which restarts the read on the newest root.
pub fn restarts_read(status: &Status, restarts_code: impl FnOnce(&str) -> bool) -> bool {
    status
        .metadata()
        .get_bin("rtdb-error-bin")
        .and_then(|value| value.to_bytes().ok())
        .and_then(|bytes| Error::decode(bytes).ok())
        .is_some_and(|error| {
            matches!(error.kind(), ErrorKind::NotFoundMissingObject) || restarts_code(&error.code)
        })
}

pub fn detail(native: Anomaly) -> Error {
    error_codec::encode_anomaly(&native)
}

#[derive(serde::Deserialize)]
struct FlightAnomaly {
    category: Native,
    code: Option<String>,
    message: Option<String>,
    #[serde(default)]
    data: std::collections::BTreeMap<String, serde_json::Value>,
}

pub fn map_read_status(status: Status) -> Status {
    if status.code() != Code::Unauthenticated {
        return map_status(status);
    }
    if status.metadata().get_bin("rtdb-error-bin").is_some() {
        return status;
    }
    let detail = error_codec::encode_code(
        rtdb_value::error::Code::new(
            "rtdb.auth/unauthenticated",
            Kind::Forbidden(ForbiddenKind::AuthenticationFailed),
        ),
        status.message(),
    );
    with_error_detail(status, detail)
}

pub fn map_status(status: Status) -> Status {
    if status.metadata().get_bin("rtdb-error-bin").is_some() {
        return status;
    }
    if let Some(bytes) = status.metadata().get_bin("xtdb-anomaly-bin")
        && let Ok(bytes) = bytes.to_bytes()
        && let Ok(native) = serde_json::from_slice::<FlightAnomaly>(&bytes)
    {
        let mut decoded =
            Anomaly::new_nullable(native.category, native.code.unwrap_or_default(), native.message);
        decoded.context = native.data;
        return anomaly(decoded);
    }
    let kind = match status.code() {
        Code::InvalidArgument | Code::OutOfRange => Kind::Incorrect(IncorrectKind::Invalid),
        Code::Unimplemented => Kind::Unsupported,
        Code::NotFound => Kind::NotFound(NotFoundKind::NotFound),
        Code::Unauthenticated => Kind::Forbidden(ForbiddenKind::AuthenticationFailed),
        Code::PermissionDenied => Kind::Forbidden(ForbiddenKind::PermissionDenied),
        Code::Aborted | Code::AlreadyExists => Kind::Conflict(ConflictKind::Conflict),
        Code::ResourceExhausted => Kind::Busy(BusyKind::Busy),
        Code::Unavailable => Kind::Unavailable(UnavailableKind::Unavailable),
        Code::DeadlineExceeded => Kind::Interrupted(InterruptedKind::DeadlineExceeded),
        Code::Cancelled => Kind::Interrupted(InterruptedKind::Cancelled),
        Code::Unknown => Kind::Interrupted(InterruptedKind::CompletionUnknown),
        _ => Kind::Fault(FaultKind::Internal),
    };
    let native = Anomaly::new(
        kind.category(),
        format!("rtdb.native/{:?}", kind.category()).to_ascii_lowercase(),
        status.message().to_owned(),
    )
    .with_typed_kind(kind.clone());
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
        let undiagnosed = detail(Anomaly::new(
            Native::Busy,
            "rtdb/erasure-pending",
            "Rewrite pending",
        ));
        assert!(undiagnosed.diagnostics.as_ref().unwrap().retry_after.is_none());

        let diagnosed = detail(
            Anomaly::new(Native::Busy, "rtdb/window-pending", "Not open yet")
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
    fn every_code_travels_unchanged_without_allowlist_and_pre_exchange_status_carries_rtdb_error_bin()
    {
        let custom = anomaly(Anomaly::new(
            Native::Fault,
            "rtdb.custom/any-code",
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
        assert_eq!(decoded.code, "rtdb.custom/any-code");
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
