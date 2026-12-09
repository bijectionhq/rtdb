use rtdb_value::error::{Anomaly, Code, IncorrectKind, InterruptedKind, Kind, UnavailableKind};

pub const PROTOCOL_VIOLATION: Code = Code::new("rtdb.pgwire/protocol-violation", Kind::Incorrect(IncorrectKind::ProtocolViolation));
pub const CONNECTION_ERROR: Code = Code::new("rtdb.pgwire/connection-error", Kind::Unavailable(UnavailableKind::Unavailable));
pub const QUERY_CANCELLED: Code = Code::new("rtdb.pgwire/query-cancelled", Kind::Interrupted(InterruptedKind::Cancelled));

pub(crate) fn protocol(message: impl Into<String>) -> Anomaly {
    Anomaly::from_code(PROTOCOL_VIOLATION, message)
}

pub(crate) fn network(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(CONNECTION_ERROR, error.to_string())
}

pub(crate) fn cancelled() -> Anomaly {
    Anomaly::from_code(QUERY_CANCELLED, "query cancelled during execution")
}

/// The SQLSTATE an error reports, derived totally from `error.kind`.
pub(crate) fn state(error: &Anomaly) -> &'static str {
    crate::sqlstate::sqlstate(&error.kind).as_str()
}

/// The SQLSTATE of an error frame about to be sent, logging uncaught internal failures.
pub(crate) fn frame_state(error: &Anomaly) -> &'static str {
    let state = crate::sqlstate::sqlstate(&error.kind).as_str();
    if crate::sqlstate::is_uncaught(&error.kind) {
        tracing::error!(code = %error.code, kind = ?error.kind, "Uncaught exception processing message: {error}");
    }
    state
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::error::{BusyKind, ConflictKind, LimitKind};

    #[test]
    fn protocol_and_cancelled_carry_typed_kinds_without_sql_state_context() {
        let violation = protocol("bad frame");
        assert!(violation.context.is_empty());
        assert_eq!(state(&violation), "08P01");

        let cancel = cancelled();
        assert!(cancel.context.is_empty());
        assert_eq!(state(&cancel), "57014");
    }

    #[test]
    fn each_kind_reports_its_postgres_state_without_code_text_matching() {
        for (kind, expected) in [
            (Kind::Busy(BusyKind::ResourceExhausted), "XX000"),
            (Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Configuration)), "53400"),
            (Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)), "54000"),
            (Kind::Incorrect(IncorrectKind::NumericValueOutOfRange), "22003"),
        ] {
            assert_eq!(state(&Anomaly::from_code(rtdb_value::error::Code::new("test/limit", kind.clone()), "detail")), expected, "{kind:?}");
        }
        assert_eq!(
            state(&Anomaly::from_code(Code::new("test/serial", Kind::Conflict(ConflictKind::SerializationFailure)), "retry")),
            "40001"
        );
        assert_eq!(
            state(&Anomaly::from_code(Code::new("test/limit", Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::BatchSize))), "big")),
            "54000"
        );
    }
}
