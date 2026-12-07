//! Exhaustive gRPC / `rtdb-error-bin` error renderer (Pass N §3.2 & DEVIATIONS Amendment 9).
//!
//! - Every pre-exchange status carries `rtdb-error-bin` with typed `kind`, `code`, `message`, and `diagnostics`.
//! - Every outcome (including `Interrupted`) states `NOT_APPLIED` or `MAY_HAVE_APPLIED`.
//! - Limits are carried as the closed `LimitKind` enum.
//! - `diagnostics.retry_after` is populated only when a producer diagnosed a delay; no fabricated default exists.
//! - Every owner code travels unchanged alongside its typed `kind` (no stable-code allowlist or re-mappers).

use std::time::Duration;

use prost::Message;
use rtdb_value::error::{
    Anomaly, AnomalyCategory as Native, BusyKind, ConflictKind, FaultKind, ForbiddenKind, IncorrectKind,
    InterruptedKind, Kind, LimitKind as NativeLimit, NotFoundKind, OutcomeEffect as NativeEffect, RouteRefusal,
    UnavailableKind,
};
use tonic::{Code, Status, metadata::MetadataValue};

use crate::v1::{
    AnomalyCategory as Category, Error, ErrorDiagnostics, ErrorKind, LimitKind as WireLimit,
    OutcomeEffect as WireEffect,
};

pub fn incorrect(message: &str) -> Status {
    anomaly(Anomaly::from_code(
        rtdb_value::error::Code::new("rtdb.native/invalid-request", Kind::Incorrect(IncorrectKind::Invalid)),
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
        rtdb_value::error::Code::new("rtdb.native/unavailable", Kind::Unavailable(UnavailableKind::Unavailable)),
        message,
    ))
}

fn grpc_code(kind: &Kind) -> Code {
    match kind {
        Kind::Incorrect(_) => Code::InvalidArgument,
        Kind::Unsupported => Code::Unimplemented,
        Kind::NotFound(_) | Kind::Route(RouteRefusal::Gone { .. }) => Code::NotFound,
        Kind::Forbidden(ForbiddenKind::AuthenticationFailed | ForbiddenKind::NoMatchingRule) => Code::Unauthenticated,
        Kind::Forbidden(ForbiddenKind::PermissionDenied) => Code::PermissionDenied,
        Kind::Conflict(_) => Code::Aborted,
        Kind::Busy(_) => Code::ResourceExhausted,
        Kind::Unavailable(_) | Kind::Route(RouteRefusal::NotHere { .. } | RouteRefusal::WriterClosing | RouteRefusal::NoWriter) => {
            Code::Unavailable
        }
        Kind::Interrupted(InterruptedKind::Cancelled) => Code::Cancelled,
        Kind::Interrupted(InterruptedKind::DeadlineExceeded) => Code::DeadlineExceeded,
        Kind::Interrupted(InterruptedKind::CompletionUnknown) => Code::Unknown,
        Kind::Fault(_) => Code::Internal,
    }
}

fn wire_category(category: Native) -> Category {
    match category {
        Native::Incorrect => Category::Incorrect,
        Native::Unsupported => Category::Unsupported,
        Native::NotFound => Category::NotFound,
        Native::Forbidden => Category::Forbidden,
        Native::Conflict => Category::Conflict,
        Native::Busy => Category::Busy,
        Native::Unavailable => Category::Unavailable,
        Native::Interrupted => Category::Interrupted,
        Native::Fault => Category::Fault,
    }
}

fn wire_kind(kind: &Kind) -> ErrorKind {
    match kind {
        Kind::Incorrect(IncorrectKind::Invalid) => ErrorKind::IncorrectInvalid,
        Kind::Incorrect(IncorrectKind::ProtocolViolation) => ErrorKind::IncorrectProtocolViolation,
        Kind::Incorrect(IncorrectKind::TransactionCharacteristicsFixed) => {
            ErrorKind::IncorrectTransactionCharacteristicsFixed
        }
        Kind::Incorrect(IncorrectKind::NumericValueOutOfRange) => ErrorKind::IncorrectNumericValueOutOfRange,
        Kind::Incorrect(IncorrectKind::InputOutOfOrder) => ErrorKind::IncorrectInputOutOfOrder,
        Kind::Incorrect(IncorrectKind::GrammarRejected) => ErrorKind::IncorrectGrammarRejected,
        Kind::Incorrect(IncorrectKind::InvalidEntityId) => ErrorKind::IncorrectInvalidEntityId,
        Kind::Incorrect(IncorrectKind::UnindexedTx) => ErrorKind::IncorrectUnindexedTx,
        Kind::Incorrect(IncorrectKind::InvalidArgText) => ErrorKind::IncorrectInvalidArgText,
        Kind::Incorrect(IncorrectKind::InvalidArgBinary) => ErrorKind::IncorrectInvalidArgBinary,
        Kind::Incorrect(IncorrectKind::UnknownBasis) => ErrorKind::IncorrectUnknownBasis,
        Kind::Incorrect(IncorrectKind::LimitExceeded(_)) => ErrorKind::IncorrectLimitExceeded,
        Kind::Unsupported => ErrorKind::Unsupported,
        Kind::NotFound(NotFoundKind::NotFound) => ErrorKind::NotFound,
        Kind::NotFound(NotFoundKind::Database) => ErrorKind::NotFoundDatabase,
        Kind::NotFound(NotFoundKind::Table) => ErrorKind::NotFoundTable,
        Kind::NotFound(NotFoundKind::MissingObject) => ErrorKind::NotFoundMissingObject,
        Kind::Forbidden(ForbiddenKind::PermissionDenied) => ErrorKind::ForbiddenPermissionDenied,
        Kind::Forbidden(ForbiddenKind::AuthenticationFailed) => ErrorKind::ForbiddenAuthenticationFailed,
        Kind::Forbidden(ForbiddenKind::NoMatchingRule) => ErrorKind::ForbiddenNoMatchingRule,
        Kind::Conflict(ConflictKind::Conflict) => ErrorKind::Conflict,
        Kind::Conflict(ConflictKind::OptimisticConflict) => ErrorKind::ConflictOptimistic,
        Kind::Conflict(ConflictKind::SerializationFailure) => ErrorKind::ConflictSerializationFailure,
        Kind::Conflict(ConflictKind::AssertFailed) => ErrorKind::ConflictAssertFailed,
        Kind::Conflict(ConflictKind::PreparedQueryOutOfDate) => ErrorKind::ConflictPreparedQueryOutOfDate,
        Kind::Conflict(ConflictKind::ReadExpired) => ErrorKind::ConflictReadExpired,
        Kind::Conflict(ConflictKind::KeyConflict) => ErrorKind::ConflictKeyConflict,
        Kind::Conflict(ConflictKind::Suspended) => ErrorKind::ConflictSuspended,
        Kind::Conflict(ConflictKind::HeadMoved) => ErrorKind::ConflictHeadMoved,
        Kind::Conflict(ConflictKind::CutUndone) => ErrorKind::ConflictCutUndone,
        Kind::Busy(BusyKind::Busy) => ErrorKind::Busy,
        Kind::Busy(BusyKind::Overloaded) => ErrorKind::BusyOverloaded,
        Kind::Busy(BusyKind::ResourceExhausted) => ErrorKind::BusyResourceExhausted,
        Kind::Busy(BusyKind::BasisAhead) => ErrorKind::BusyBasisAhead,
        Kind::Busy(BusyKind::ErasurePending) => ErrorKind::BusyErasurePending,
        Kind::Unavailable(UnavailableKind::Unavailable) => ErrorKind::Unavailable,
        Kind::Unavailable(UnavailableKind::Stopping) => ErrorKind::UnavailableStopping,
        Kind::Unavailable(UnavailableKind::PeerIo) => ErrorKind::UnavailablePeerIo,
        Kind::Unavailable(UnavailableKind::TerminalUnsealed) => ErrorKind::UnavailableTerminalUnsealed,
        Kind::Unavailable(UnavailableKind::ReadRestartsExhausted) => ErrorKind::UnavailableReadRestartsExhausted,
        Kind::Interrupted(InterruptedKind::Cancelled) => ErrorKind::InterruptedCancelled,
        Kind::Interrupted(InterruptedKind::DeadlineExceeded) => ErrorKind::InterruptedDeadlineExceeded,
        Kind::Interrupted(InterruptedKind::CompletionUnknown) => ErrorKind::InterruptedCompletionUnknown,
        Kind::Fault(FaultKind::Internal) => ErrorKind::FaultInternal,
        Kind::Fault(FaultKind::CorruptObject) => ErrorKind::FaultCorruptObject,
        Kind::Route(RouteRefusal::Gone { .. }) => ErrorKind::RouteGone,
        Kind::Route(RouteRefusal::NotHere { .. }) => ErrorKind::RouteNotHere,
        Kind::Route(RouteRefusal::WriterClosing) => ErrorKind::RouteWriterClosing,
        Kind::Route(RouteRefusal::NoWriter) => ErrorKind::RouteNoWriter,
    }
}

fn wire_effect(effect: NativeEffect) -> WireEffect {
    match effect {
        NativeEffect::NotApplied => WireEffect::NotApplied,
        NativeEffect::MayHaveApplied => WireEffect::MayHaveApplied,
    }
}

fn wire_limit(limit: NativeLimit) -> WireLimit {
    match limit {
        NativeLimit::MemoryBudget => WireLimit::MemoryBudget,
        NativeLimit::Configuration => WireLimit::Configuration,
        NativeLimit::Program => WireLimit::Program,
        NativeLimit::MessageSize => WireLimit::MessageSize,
        NativeLimit::RequestSize => WireLimit::RequestSize,
        NativeLimit::QuerySpill => WireLimit::QuerySpill,
        NativeLimit::BatchSize => WireLimit::BatchSize,
        NativeLimit::KeySize => WireLimit::KeySize,
        NativeLimit::RowCount => WireLimit::RowCount,
    }
}

fn proto_duration(delay: Duration) -> prost_types::Duration {
    prost_types::Duration {
        seconds: i64::try_from(delay.as_secs()).unwrap_or(i64::MAX),
        nanos: delay.subsec_nanos() as i32,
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
    status.metadata().get_bin("rtdb-error-bin")
        .and_then(|value| value.to_bytes().ok())
        .and_then(|bytes| Error::decode(bytes).ok())
        .is_some_and(|error| {
            matches!(error.kind(), ErrorKind::NotFoundMissingObject) || restarts_code(&error.code)
        })
}

pub fn detail(native: Anomaly) -> Error {
    let kind = native.typed_kind();
    let category = wire_category(kind.category());
    let message = native.message.as_deref().unwrap_or(native.code.as_str());
    Error {
        category: category as i32,
        code: native.code.clone(),
        message: message.to_owned(),
        feature: native
            .context
            .get("feature")
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned),
        kind: wire_kind(kind) as i32,
        diagnostics: Some(ErrorDiagnostics {
            retry_after: native.retry_after().map(proto_duration),
            effect: wire_effect(native.effect()) as i32,
            limit: native.limit().map(|limit| wire_limit(limit) as i32),
        }),
    }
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
    let kind = Kind::Forbidden(ForbiddenKind::AuthenticationFailed);
    let detail = Error {
        category: Category::Forbidden as i32,
        code: "rtdb.auth/unauthenticated".into(),
        message: status.message().into(),
        feature: None,
        kind: wire_kind(&kind) as i32,
        diagnostics: Some(ErrorDiagnostics {
            retry_after: None,
            effect: WireEffect::NotApplied as i32,
            limit: None,
        }),
    };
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
        let mut decoded = Anomaly::new_nullable(native.category, native.code.unwrap_or_default(), native.message);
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
    let mut mapped = as_status(
        &kind,
        Error {
            category: wire_category(kind.category()) as i32,
            code: format!("rtdb.native/{:?}", kind.category()).to_ascii_lowercase(),
            message: status.message().to_owned(),
            feature: None,
            kind: wire_kind(&kind) as i32,
            diagnostics: Some(ErrorDiagnostics {
                retry_after: None,
                effect: wire_effect(kind.effect()) as i32,
                limit: kind.limit().map(|limit| wire_limit(limit) as i32),
            }),
        },
    );
    for key in ["set-cookie", "authorization"] {
        if let Some(value) = status.metadata().get(key) {
            mapped.metadata_mut().insert(key, value.clone());
        }
    }
    mapped
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::error::Code as ErrorCode;

    #[test]
    fn interrupted_leaves_map_to_three_distinct_grpc_codes_and_effects() {
        for (leaf, grpc, effect) in [
            (InterruptedKind::Cancelled, Code::Cancelled, WireEffect::NotApplied),
            (InterruptedKind::DeadlineExceeded, Code::DeadlineExceeded, WireEffect::NotApplied),
            (InterruptedKind::CompletionUnknown, Code::Unknown, WireEffect::MayHaveApplied),
        ] {
            let status = anomaly(Anomaly::from_code(
                ErrorCode::new("rtdb.session/interrupted", Kind::Interrupted(leaf)),
                "interrupted",
            ));
            assert_eq!(status.code(), grpc);
            let bytes = status.metadata().get_bin("rtdb-error-bin").unwrap().to_bytes().unwrap();
            let decoded = Error::decode(bytes).unwrap();
            let diag = decoded.diagnostics.unwrap();
            assert_eq!(diag.effect, effect as i32);
            assert!(diag.retry_after.is_none());
        }
    }

    #[test]
    fn retry_after_is_present_only_when_diagnosed_with_no_fabricated_default() {
        let undiagnosed = detail(Anomaly::new(Native::Busy, "rtdb/erasure-pending", "Rewrite pending"));
        assert!(undiagnosed.diagnostics.as_ref().unwrap().retry_after.is_none());

        let diagnosed = detail(
            Anomaly::new(Native::Busy, "rtdb/window-pending", "Not open yet")
                .with_retry_after(Duration::from_millis(42)),
        );
        let delay = diagnosed.diagnostics.as_ref().unwrap().retry_after.as_ref().unwrap();
        assert_eq!((delay.seconds, delay.nanos), (0, 42_000_000));
    }

    #[test]
    fn every_code_travels_unchanged_without_allowlist_and_pre_exchange_status_carries_rtdb_error_bin() {
        let custom = anomaly(Anomaly::new(Native::Fault, "rtdb.custom/any-code", "detail"));
        assert_eq!(custom.code(), Code::Internal);
        let decoded = Error::decode(custom.metadata().get_bin("rtdb-error-bin").unwrap().to_bytes().unwrap()).unwrap();
        assert_eq!(decoded.code, "rtdb.custom/any-code");
        assert_eq!(decoded.diagnostics.unwrap().effect, WireEffect::MayHaveApplied as i32);

        let mapped = map_status(Status::resource_exhausted("busy"));
        let decoded = Error::decode(mapped.metadata().get_bin("rtdb-error-bin").unwrap().to_bytes().unwrap()).unwrap();
        assert!(decoded.diagnostics.unwrap().retry_after.is_none());
    }
}
