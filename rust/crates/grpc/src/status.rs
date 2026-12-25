//! Status helpers shared by the RTDB gRPC services.

use rtdb_value::{ending::{Stop, StopReason, WriteState}, error::{Anomaly, Key, Kind, OutcomeEffect, UnsupportedKind, WriteEnd}};
use rtdb_wire::grpc::{anomaly, as_status, decode_status_anomaly, detail};
use tonic::{Code, Status};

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

pub fn invalid(message: impl Into<String>) -> Status { Status::invalid_argument(message) }

/// The status that leaves for `error`. A read that goes on from an earlier page, or under the ticket of an earlier answer
/// (`continues`), says of no event which one ended it.
pub fn page_status(continues: bool, error: Status) -> Status {
    if !continues { return error; }
    match decode_status_anomaly(&error) {
        Some(native) => anomaly(rtdb_database::read_progress::page_refusal(continues, native)),
        None => error,
    }
}

/// What a call is told that `stop` ended while its write stood at `write`.
pub fn stopped(stop: Stop, write: WriteState) -> Anomaly {
    Anomaly::stopped(stop, write, |reason| match reason {
        StopReason::StatementTimeout => Anomaly::from_code(crate::errors::STATEMENT_TIMEOUT, "The statement time of the node ran out"),
        StopReason::DeadlineExceeded => Anomaly::from_code(crate::errors::STATUS_DEADLINE_EXCEEDED, "The request deadline expired"),
        StopReason::Cancelled => Anomaly::from_code(crate::errors::STATUS_CANCELLED, "The call was cancelled"),
    })
}

/// The status of a cancelled call that wrote nothing.
pub fn cancelled() -> Status {
    anomaly(stopped(Stop::Cancel, WriteState::Reads))
}

/// `error` as the end of a call whose write stood at `write`: it keeps its reason.
pub fn with_write(error: Status, write: WriteState) -> Status {
    if write.effect() == OutcomeEffect::NotApplied {
        return error;
    }
    let error = map_status(error);
    decode_status_anomaly(&error).map_or(error, |reason| anomaly(reason.with_write(write)))
}

/// The end of a write call that `status` refused before any write of it, with its key at `key`. It keeps its reason.
pub fn refused_write(status: Status, key: Key) -> WriteEnd {
    let status = map_status(status);
    let reason = decode_status_anomaly(&status)
        .unwrap_or_else(|| Anomaly::from_code(crate::errors::STATUS_FAULT, status.message().to_owned()));
    WriteEnd::before(reason, key)
}

/// The status of a write call that ended without its answer. No other place gives such a call its effect.
pub fn write_end(end: WriteEnd) -> Status { anomaly(end.into_anomaly()) }

/// `error` as the end of a load whose earlier batches committed, `rows` rows of them.
pub fn after_committed_rows(error: Status, rows: u64) -> Status {
    let error = map_status(error);
    decode_status_anomaly(&error).map_or(error, |reason| anomaly(reason.after_committed_rows(rows)))
}

pub fn arrow(error: impl std::fmt::Display) -> Status { Status::invalid_argument(error.to_string()) }
pub fn flight_unsupported() -> Status { Status::unimplemented("Flight operation is not supported") }

#[cfg(test)]
mod tests {
    use prost::Message;
    use rtdb_value::error::{Code as ErrorCode, FaultKind};
    use rtdb_wire::error::v1::{Error, OutcomeEffect as WireEffect};

    use super::*;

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

#[cfg(test)]
mod flight_tests {
    use rtdb_value::error::Kind;
    use tonic::Code;

    use rtdb_value::error::Anomaly;
    use rtdb_wire::grpc::{anomaly, decode_status_anomaly};

    #[test]
    fn an_unsettled_status_keeps_its_reason_and_may_have_applied() {
        use rtdb_value::error::OutcomeEffect;

        for (error, code) in [(super::cancelled(), Code::Cancelled), (tonic::Status::resource_exhausted("full"), Code::ResourceExhausted)] {
            let definite = decode_status_anomaly(&super::map_status(error.clone())).unwrap();
            assert_eq!(definite.effect(), OutcomeEffect::NotApplied);
            assert_eq!(super::with_write(error.clone(), super::WriteState::NotSent).code(), code);
            let unsettled = super::with_write(error, super::WriteState::MaybeHeld);
            assert_eq!(unsettled.code(), code);
            let reason = decode_status_anomaly(&unsettled).unwrap();
            assert_eq!(reason.kind, definite.kind);
            assert_eq!(reason.effect(), OutcomeEffect::MayHaveApplied);
        }
    }

    #[test]
    fn a_flight_error_is_the_typed_rtdb_error_with_its_kind_status_and_no_xtdb_projection() {
        let conflict = Anomaly::from_code(rtdb_value::error::Code::new("rtdb.native-api/conflict", rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::AssertFailed)), "conflict")
            .with_context("key", 42.into());
        let rendered = anomaly(conflict.clone());
        assert_eq!(rendered.code(), Code::Aborted);
        assert!(rendered.metadata().get_bin("xtdb-anomaly-bin").is_none());
        let decoded = decode_status_anomaly(&rendered).unwrap();
        assert_eq!((decoded.code, decoded.message), (conflict.kind.code(), conflict.message));
        assert_eq!(decoded.kind, conflict.kind);
        let forbidden = anomaly(Anomaly::from_code(rtdb_value::error::Code::new("rtdb.native-api/auth", rtdb_value::error::Kind::Forbidden(rtdb_value::error::ForbiddenKind::PermissionDenied)), "denied"));
        assert_eq!(forbidden.code(), Code::PermissionDenied);
        assert_eq!(decode_status_anomaly(&forbidden).unwrap().kind, rtdb_value::error::Kind::Forbidden(rtdb_value::error::ForbiddenKind::PermissionDenied));
    }

    #[test]
    fn an_absent_message_renders_the_code_not_an_xtdb_class_name() {
        let rendered = anomaly(Anomaly {
            message: None,
            ..Anomaly::from_code(rtdb_value::error::Code::new("test/error", rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::Busy)), "")
        });
        assert_eq!(rendered.code(), Code::ResourceExhausted);
        assert_eq!(rendered.message(), "test/error");
    }
}
