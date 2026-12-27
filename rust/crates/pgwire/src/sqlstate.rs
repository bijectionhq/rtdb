//! SQLSTATE follows the typed public code, never the producer's spelling or message.

use rtdb_value::error::{
    public, BusyKind, Code, ConflictKind, ForbiddenKind, IncorrectKind, InterruptedKind, Kind, LimitKind, NotFoundKind,
    RouteRefusal, UnavailableKind,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SqlState(pub &'static str);

impl SqlState {
    pub const fn as_str(self) -> &'static str {
        self.0
    }
}

/// Only codes with a distinct SQLSTATE refine the family's default.
pub const fn sqlstate(code: &Code) -> SqlState {
    let state = match code.detail {
        Some(public::FOUNDER_AUTHORITY_INTEGRITY) => "XX001",
        Some(public::NOT_A_FOUNDER | public::FUSION_IMAGE_CONFLICT) => "22023",
        Some(public::CLIENT_ADMISSION_TAG_TOO_LARGE) => "54000",
        Some(public::TRANSACTION_CHARACTERISTICS_FIXED) => "25001",
        Some(public::UNINDEXED_TX) => "0B000",
        Some(public::INVALID_ARG_TEXT) => "22P02",
        Some(public::INVALID_ARG_BINARY) => "22P03",
        Some(public::RESERVED_COLUMN) => "42939",
        Some(public::TABLE) => "42P01",
        Some(public::UNIT_ERASED_SINCE_DECISION | public::KEY_CONFLICT | public::GENERATION_ENDED | public::ERASURE_PENDING | public::NEED_READS | public::READ_RESTARTS_EXHAUSTED) => "40001",
        Some(public::ASSERT_FAILED) => "P0004",
        Some(public::DUPLICATE) => "23505",
        Some(public::CAPACITY_EXCEEDED | public::GENERATION_BELOW_FLOOR) => "23514",
        Some(public::PREPARED_QUERY_OUT_OF_DATE) => "0A000",
        Some(public::FENCE_VALUE_CHANGED | public::FENCES_UNCONFIRMED | public::FENCE_LINEAGE_SUPERSEDED | public::GLOBAL_CHANGED | public::RETRY_BIRTH_REBOUND) => "55000",
        Some(public::STAGING_EXHAUSTED | public::FLUSH_PRESSURE | public::LOG_FULL | public::ERASURE_BEHIND) => "53000",
        Some(public::SPAN_BUSY) => "55P03",
        _ => return kind_state(&code.kind),
    };
    SqlState(state)
}

const fn kind_state(kind: &Kind) -> SqlState {
    SqlState(match kind {
        Kind::Incorrect(IncorrectKind::Invalid) => "08P01",
        Kind::Incorrect(IncorrectKind::NumericValueOutOfRange) => "22003",
        Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Configuration)) => "53400",
        Kind::Incorrect(IncorrectKind::LimitExceeded(_) | IncorrectKind::RowPageUnbounded) => "54000",
        Kind::Unsupported(_) => "0A000",
        Kind::NotFound(NotFoundKind::Database) | Kind::Route(RouteRefusal::Gone) => "3D000",
        Kind::NotFound(NotFoundKind::NotFound | NotFoundKind::KeyExpired | NotFoundKind::NotRetained) => "XX000",
        Kind::Forbidden(ForbiddenKind::NoMatchingRule) => "28000",
        Kind::Forbidden(ForbiddenKind::AuthenticationFailed) => "28P01",
        Kind::Forbidden(ForbiddenKind::PermissionDenied) => "42501",
        Kind::Conflict(ConflictKind::SerializationFailure | ConflictKind::OptimisticConflict | ConflictKind::ReadExpired
            | ConflictKind::RankedContinuationStale | ConflictKind::EraseRetired | ConflictKind::PublicationMoved { .. }
            | ConflictKind::PublicationAbandoned { .. } | ConflictKind::StagedErased { .. } | ConflictKind::StagedRestored { .. }) => "40001",
        Kind::Conflict(ConflictKind::ReservationStockExhausted(_)) => "53400",
        Kind::Conflict(ConflictKind::IncarnationChanged | ConflictKind::RetryHistoryLost | ConflictKind::RetryAnotherPlace) => "55000",
        Kind::Conflict(ConflictKind::Conflict | ConflictKind::CutUndone | ConflictKind::Fenced | ConflictKind::BirthPoolUncovered
            | ConflictKind::Erased { .. } | ConflictKind::RetryUnverifiable { .. }) => "XX000",
        Kind::Busy(BusyKind::Overloaded(rtdb_value::error::Overload::Connections)) => "53300",
        Kind::Busy(BusyKind::Overloaded(_) | BusyKind::ResourceExhausted) => "53000",
        Kind::Busy(BusyKind::Busy) => "55000",
        Kind::Unavailable(UnavailableKind::Stopping) => "57P01",
        Kind::Unavailable(_) | Kind::Fault(_) => "XX000",
        Kind::Interrupted(InterruptedKind::CompletionUnknown) => "40003",
        Kind::Interrupted(_) => "57014",
        Kind::Route(RouteRefusal::Moved { .. }) => "08004",
        Kind::Route(RouteRefusal::NotHere { .. } | RouteRefusal::WriterClosing | RouteRefusal::NoWriter | RouteRefusal::NotSeat) => "57P01",
    })
}

pub const fn is_uncaught(code: &Code) -> bool {
    match code.detail {
        Some(public::FOUNDER_UNDECLARED | public::FENCE_REBUILD_UNKNOWN | public::TABLE | public::READ_RESTARTS_EXHAUSTED) => false,
        _ => matches!(code.kind, Kind::Fault(_)
            | Kind::Unavailable(UnavailableKind::Unavailable | UnavailableKind::Stopping | UnavailableKind::PeerIo
                | UnavailableKind::TerminalUnsealed | UnavailableKind::KeyMissing | UnavailableKind::ReplicationDiffers)
            | Kind::NotFound(NotFoundKind::NotFound | NotFoundKind::KeyExpired | NotFoundKind::NotRetained)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::error::FaultKind;

    #[test]
    fn erasure_refusals_have_distinct_pgwire_sqlstates() {
        for (kind, state) in [
            (public::UNIT_ERASED_SINCE_DECISION.code(), "40001"),
            (Kind::Conflict(ConflictKind::EraseRetired).code(), "40001"),
            (public::ERASURE_BEHIND.code(), "53000"),
            (public::ERASE_STAGING_HELD.code(), "55000"),
        ] {
            assert_eq!(sqlstate(&kind), SqlState(state));
            assert!(!is_uncaught(&kind));
        }
    }

    #[test]
    fn interrupted_and_transaction_characteristic_leaves_map_to_distinct_sqlstates() {
        assert_eq!(sqlstate(&Kind::Interrupted(InterruptedKind::Cancelled).code()), SqlState("57014"));
        assert_eq!(sqlstate(&Kind::Interrupted(InterruptedKind::DeadlineExceeded).code()), SqlState("57014"));
        assert_eq!(sqlstate(&Kind::Interrupted(InterruptedKind::CompletionUnknown).code()), SqlState("40003"));
        assert_eq!(sqlstate(&public::TRANSACTION_CHARACTERISTICS_FIXED.code()), SqlState("25001"));
    }

    #[test]
    fn auth_route_conflict_and_limit_leaves_map_exhaustively() {
        assert_eq!(sqlstate(&Kind::Forbidden(ForbiddenKind::NoMatchingRule).code()), SqlState("28000"));
        assert_eq!(sqlstate(&Kind::Forbidden(ForbiddenKind::AuthenticationFailed).code()), SqlState("28P01"));
        assert_eq!(sqlstate(&Kind::Forbidden(ForbiddenKind::PermissionDenied).code()), SqlState("42501"));
        assert_eq!(sqlstate(&public::CONSTRAINT_ABOVE_WRITER.code()), SqlState("42501"));
        assert_eq!(sqlstate(&Kind::NotFound(NotFoundKind::Database).code()), SqlState("3D000"));
        assert_eq!(sqlstate(&Kind::Conflict(ConflictKind::SerializationFailure).code()), SqlState("40001"));
        assert_eq!(sqlstate(&public::GLOBAL_CHANGED.code()), SqlState("55000"));
        assert_eq!(sqlstate(&public::ASSERT_FAILED.code()), SqlState("P0004"));
        assert_eq!(sqlstate(&public::CAPACITY_EXCEEDED.code()), SqlState("23514"));
        use rtdb_value::error::{ReservationStock, ReservationStockExhaustion};
        let exhaustion = ReservationStockExhaustion { stock: ReservationStock::Count };
        assert_eq!(sqlstate(&Kind::Conflict(ConflictKind::ReservationStockExhausted(exhaustion)).code()), SqlState("53400"));
        assert_eq!(sqlstate(&Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Configuration)).code()), SqlState("53400"));
        assert_eq!(sqlstate(&Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)).code()), SqlState("54000"));
        assert_eq!(sqlstate(&Kind::Incorrect(IncorrectKind::RowPageUnbounded).code()), SqlState("54000"));
        assert_eq!(sqlstate(&Kind::Incorrect(IncorrectKind::NumericValueOutOfRange).code()), SqlState("22003"));
        assert_eq!(sqlstate(&Kind::Route(RouteRefusal::Gone).code()), SqlState("3D000"));
        assert_eq!(sqlstate(&Kind::Route(RouteRefusal::Moved { pool: "b".into(), generation: 2 }).code()), SqlState("08004"));
        assert_eq!(sqlstate(&Kind::Route(RouteRefusal::NotHere { redirect: None }).code()), SqlState("57P01"));
        assert_eq!(sqlstate(&Kind::Route(RouteRefusal::WriterClosing).code()), SqlState("57P01"));
        assert_eq!(sqlstate(&Kind::Unavailable(UnavailableKind::Stopping).code()), SqlState("57P01"));
    }

    #[test]
    fn decision_leaves_render_as_their_family_rendered_before_the_leaf() {
        for leaf in [public::INVALID_PREDICATE.code(), public::PIN_CONFLICT.code(), public::OUT_OF_WINDOW.code(), public::MEMBER_IPV4.code()] {
            assert_eq!(sqlstate(&leaf), sqlstate(&Kind::Incorrect(IncorrectKind::Invalid).code()));
        }
        for limit in [LimitKind::MemoryBudget, LimitKind::RowDeadlines, LimitKind::SeriesBytes] {
            assert_eq!(sqlstate(&Kind::Incorrect(IncorrectKind::LimitExceeded(limit)).code()), SqlState("54000"));
        }
        for leaf in [Kind::NotFound(NotFoundKind::KeyExpired).code(), public::CUT_RETIRED.code(), Kind::NotFound(NotFoundKind::NotRetained).code(), public::CUT_UNSEALABLE.code(), public::INCOMPLETE_HISTORY.code()] {
            assert_eq!(sqlstate(&leaf), sqlstate(&Kind::NotFound(NotFoundKind::NotFound).code()));
            assert!(is_uncaught(&leaf));
        }
        for leaf in [public::OUT_OF_SCOPE.code(), public::ID_TAKEN.code(), public::IMMUTABLE_LINEAGE.code(), public::NOT_OWNER.code()] {
            assert_eq!(sqlstate(&leaf), SqlState("42501"));
        }
        for leaf in [
            Kind::Conflict(ConflictKind::Fenced).code(), public::WRITER_EPOCH_STALE.code(), public::QUARANTINED.code(), public::NAME_TAKEN.code(),
            public::FORK_RESERVATION_MISSING.code(), public::FORK_ATTACH_SELECTED.code(), public::FORK_DISCARD_SELECTED.code(),
            public::FORK_ID_SPENT.code(),
            public::BIRTH_ENDED_UNBORN.code(),
            Kind::Conflict(ConflictKind::BirthPoolUncovered).code(),
            public::RESTORE_GIVEN_UP.code(),
            public::LEDGER_OVERTAKEN.code(),
            public::CLOCK_REFUSED.code(), public::SUCCESSOR_MOVED.code(), public::LOSS_REFUTED.code(), public::STANDING_STATE.code(),
            Kind::Conflict(ConflictKind::Erased { unit: b"u".to_vec() }).code(),
            public::EXPIRED.code(),
            public::ROW_ABSENT.code(),
            public::POOL_NOT_EMPTY.code(),
            public::POOL_CLOSED.code(),
            public::SHARD_LATE.code(),
        ] {
            assert_eq!(sqlstate(&leaf), sqlstate(&Kind::Conflict(ConflictKind::Conflict).code()));
        }
        for (leaf, was) in [
            (public::NOT_DISPOSED.code(), Kind::Incorrect(IncorrectKind::Invalid).code()),
            (public::NOT_ENDED.code(), Kind::Incorrect(IncorrectKind::Invalid).code()),
            (public::NO_HEAD.code(), Kind::NotFound(NotFoundKind::NotFound).code()),
            (public::LOG_UNAVAILABLE.code(), Kind::Unavailable(UnavailableKind::Unavailable).code()),
            (public::SEGMENT_EXPIRED.code(), Kind::Unavailable(UnavailableKind::Unavailable).code()),
            (Kind::Unavailable(UnavailableKind::ReplicationDiffers).code(), Kind::Unavailable(UnavailableKind::Unavailable).code()),
            (public::PLAIN_COMMITMENT.code(), Kind::Fault(FaultKind::Internal).code()),
            (public::NON_ERASE_RECORD.code(), Kind::Fault(FaultKind::Internal).code()),
            (public::DISPOSED_MARK_LOST.code(), Kind::Fault(FaultKind::Internal).code()),
            (public::ERASURE_INCIDENT.code(), Kind::Fault(FaultKind::Internal).code()),
            (Kind::Fault(FaultKind::UnrecordableDecision).code(), Kind::Fault(FaultKind::Internal).code()),
        ] {
            assert_eq!((sqlstate(&leaf), is_uncaught(&leaf)), (sqlstate(&was), is_uncaught(&was)), "{leaf:?}");
        }
    }
}
