use rtdb_value::{ending::WriteState, error::{Anomaly, Code, IncorrectKind, InterruptedKind, Kind, UnavailableKind}};

pub const PROTOCOL_VIOLATION: Code = Code::new("rtdb.pgwire/protocol-violation", Kind::Incorrect(IncorrectKind::ProtocolViolation));
pub const CONNECTION_ERROR: Code = Code::new("rtdb.pgwire/connection-error", Kind::Unavailable(UnavailableKind::Unavailable));
pub const QUERY_CANCELLED: Code = Code::new("rtdb.pgwire/query-cancelled", Kind::Interrupted(InterruptedKind::Cancelled));

pub(crate) fn protocol(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(PROTOCOL_VIOLATION, message)
}

pub(crate) fn failed_transaction() -> Anomaly {
    Anomaly::from_code(
        rtdb_session::errors::TX_FAILED,
        "current transaction is aborted, commands ignored until ROLLBACK is received",
    )
}

pub(crate) fn network(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(CONNECTION_ERROR, error.to_string())
}

/// The transport could not take a frame: the client can see nothing more on this connection, so the protocol loop
/// ends it instead of reporting.
#[derive(Debug)]
pub(crate) struct DeliveryFailure(Anomaly);

impl DeliveryFailure {
    pub(crate) fn into_anomaly(self) -> Anomaly { self.0 }
}

/// How one protocol step fails.
#[derive(Debug)]
pub(crate) enum Failure {
    /// The statement or message is refused: the client is told, and the connection goes on.
    Refused(Anomaly),
    /// The answer could not be delivered: the connection ends.
    Delivery(DeliveryFailure),
}

impl Failure {
    /// The failure of a step whose write stood at `write`. A client that gets no answer needs none.
    pub(crate) fn with_write(self, write: WriteState) -> Self {
        match self {
            Self::Refused(error) => Self::Refused(error.with_write(write)),
            Self::Delivery(failure) => Self::Delivery(failure),
        }
    }

    /// The anomaly the connection ends with, where nothing distinguishes the two any more.
    pub(crate) fn into_anomaly(self) -> Anomaly {
        match self {
            Self::Refused(error) => error,
            Self::Delivery(failure) => failure.into_anomaly(),
        }
    }
}

impl From<Anomaly> for Failure {
    fn from(error: Anomaly) -> Self { Self::Refused(error) }
}

impl From<DeliveryFailure> for Failure {
    fn from(failure: DeliveryFailure) -> Self { Self::Delivery(failure) }
}

/// A protocol step, which writes to the client.
pub(crate) type Step<T> = std::result::Result<T, Failure>;

/// The transport failed to take a frame.
pub(crate) fn delivery(cause: impl std::fmt::Display) -> Failure {
    Failure::Delivery(DeliveryFailure(network(cause)))
}

pub(crate) fn cancelled() -> Anomaly {
    Anomaly::from_code(QUERY_CANCELLED, "query cancelled during execution")
}

/// Whether the client must be told that a write may have applied, whatever else is said.
pub(crate) fn write_unsettled(error: &Anomaly) -> bool {
    error.prior_use_unknown() || error.is(&Kind::Interrupted(InterruptedKind::CompletionUnknown))
}

/// The SQLSTATE an error reports: `40003` (statement completion unknown) for a refusal that leaves its write's outcome
/// unknown, whatever its reason, so a client never reads a retryable not-applied state for a write that may have
/// applied; otherwise derived totally from `error.kind`. The reason stays in the frame's message and detail.
pub(crate) fn state(error: &Anomaly) -> &'static str {
    if error.prior_use_unknown() {
        return crate::sqlstate::sqlstate(&Kind::Interrupted(InterruptedKind::CompletionUnknown)).as_str();
    }
    crate::sqlstate::sqlstate(&error.kind).as_str()
}

/// The SQLSTATE of an error frame about to be sent, logging uncaught internal failures.
pub(crate) fn frame_state(error: &Anomaly) -> &'static str {
    let reported = state(error);
    if crate::sqlstate::is_uncaught(&error.kind) {
        // The message goes to its client alone: it can quote what the statement read.
        tracing::error!(code = %error.code.name, kind = %error.kind.name(), "Uncaught exception processing a message");
    }
    reported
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
    fn a_delivery_failure_is_typed_apart_from_a_refusal_of_the_same_kind() {
        let delivered = delivery("broken pipe");
        assert!(matches!(delivered, Failure::Delivery(_)));
        let refused = Failure::from(Anomaly::from_code(crate::errors::POOL_CAPACITY, "pool full"));
        assert!(matches!(refused, Failure::Refused(_)));
        let ended = delivered.into_anomaly();
        assert_eq!(ended.code, CONNECTION_ERROR);
        assert_eq!(ended.kind, refused.into_anomaly().kind);
    }

    #[test]
    fn a_refusal_that_leaves_its_write_outcome_unknown_reports_completion_unknown() {
        let serial = Anomaly::from_code(Code::new("test/serial", Kind::Conflict(ConflictKind::SerializationFailure)), "retry");
        assert_eq!(state(&serial), "40001");
        assert_eq!(state(&serial.clone().with_prior_use_unknown()), "40003");
        assert_eq!(frame_state(&serial.with_prior_use_unknown()), "40003");
        let busy = Anomaly::from_code(Code::new("test/behind", Kind::Busy(BusyKind::ErasureBehind)), "behind");
        assert_eq!(state(&busy.with_prior_use_unknown()), "40003");
    }

    #[test]
    fn each_kind_reports_its_postgres_state_without_code_text_matching() {
        for (kind, expected) in [
            (Kind::Busy(BusyKind::ResourceExhausted), "53000"),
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
