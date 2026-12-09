//! Flight's anomaly renderer: the one gRPC renderer, `crate::error::anomaly` (status code by kind plus
//! `rtdb-error-bin`, Pass N §3.2). Flight carries no second, XTDB-shaped error projection (Pass H D12).

use rtdb_value::error::Anomaly;
use tonic::Status;

pub fn status(error: Anomaly) -> Status { crate::error::anomaly(error) }

pub fn invalid(message: impl Into<String>) -> Status { Status::invalid_argument(message) }
pub fn cancelled() -> Status { Status::cancelled("Flight call cancelled") }
pub fn arrow(error: impl std::fmt::Display) -> Status { Status::invalid_argument(error.to_string()) }
pub fn unsupported() -> Status { Status::unimplemented("Flight operation is not supported") }

#[cfg(test)]
mod tests {
    use rtdb_value::error::{ConflictKind, Kind};
    use tonic::Code;

    use super::*;

    #[test]
    fn a_flight_error_is_the_typed_rtdb_error_with_its_kind_status_and_no_xtdb_projection() {
        let conflict = Anomaly::from_code(rtdb_value::error::Code::new("rtdb.native-api/conflict", rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::AssertFailed)), "conflict")
            .with_context("key", 42.into());
        let rendered = status(conflict.clone());
        assert_eq!(rendered.code(), Code::Aborted);
        assert!(rendered.metadata().get_bin("xtdb-anomaly-bin").is_none());
        let decoded = crate::error::decode_status_anomaly(&rendered).unwrap();
        assert_eq!((decoded.code, decoded.message), (conflict.kind.code(), conflict.message));
        assert_eq!(decoded.kind, conflict.kind);
        let forbidden = status(Anomaly::from_code(rtdb_value::error::Code::new("rtdb.native-api/auth", rtdb_value::error::Kind::Forbidden(rtdb_value::error::ForbiddenKind::PermissionDenied)), "denied"));
        assert_eq!(forbidden.code(), Code::PermissionDenied);
        assert_eq!(crate::error::decode_status_anomaly(&forbidden).unwrap().kind, rtdb_value::error::Kind::Forbidden(rtdb_value::error::ForbiddenKind::PermissionDenied));
    }

    #[test]
    fn an_absent_message_renders_the_code_not_an_xtdb_class_name() {
        let rendered = status(Anomaly {
            message: None,
            ..Anomaly::from_code(rtdb_value::error::Code::new("test/error", rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::Busy)), "")
        });
        assert_eq!(rendered.code(), Code::ResourceExhausted);
        assert_eq!(rendered.message(), "test/error");
    }
}
