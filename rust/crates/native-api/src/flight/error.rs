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
    use rtdb_value::error::{AnomalyCategory, ConflictKind, Kind};
    use tonic::Code;

    use super::*;

    #[test]
    fn a_flight_error_is_the_typed_rtdb_error_with_its_kind_status_and_no_xtdb_projection() {
        let conflict = Anomaly::new(AnomalyCategory::Conflict, "rtdb.native-api/conflict", "conflict")
            .with_kind(Kind::Conflict(ConflictKind::AssertFailed))
            .with_context("key", 42.into());
        let rendered = status(conflict.clone());
        assert_eq!(rendered.code(), Code::Aborted);
        assert!(rendered.metadata().get_bin("xtdb-anomaly-bin").is_none());
        let decoded = crate::error::decode_status_anomaly(&rendered).unwrap();
        assert_eq!((decoded.kind, decoded.code, decoded.message), (conflict.kind, conflict.code, conflict.message));
        let forbidden = status(Anomaly::new(AnomalyCategory::Forbidden, "rtdb.native-api/auth", "denied"));
        assert_eq!(forbidden.code(), Code::PermissionDenied);
        assert_eq!(crate::error::decode_status_anomaly(&forbidden).unwrap().code, "rtdb.native-api/auth");
    }

    #[test]
    fn an_absent_message_renders_the_code_not_an_xtdb_class_name() {
        let rendered = status(Anomaly::new_nullable(AnomalyCategory::Busy, "test/error", None));
        assert_eq!(rendered.code(), Code::ResourceExhausted);
        assert_eq!(rendered.message(), "test/error");
    }
}
