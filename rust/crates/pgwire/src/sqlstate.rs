//! Total, exhaustive SQLSTATE renderer over `rtdb_value::error::Kind`.
//!
//! No code-text table and no `"sql-state"` context fallthrough exist: every PostgreSQL error code is derived solely
//! from the anomaly's typed `Kind`.

use rtdb_value::error::{
    BusyKind, ConflictKind, FaultKind, ForbiddenKind, IncorrectKind, InterruptedKind, Kind, LimitKind, NotFoundKind,
    RouteRefusal, UnavailableKind,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SqlState(pub &'static str);

impl SqlState {
    pub const fn as_str(self) -> &'static str {
        self.0
    }
}

/// Maps every Foundation `Kind` exhaustively to its PostgreSQL SQLSTATE.
pub const fn sqlstate(kind: &Kind) -> SqlState {
    match kind {
        Kind::Incorrect(leaf) => match leaf {
            IncorrectKind::Invalid
            | IncorrectKind::ProtocolViolation
            | IncorrectKind::InputOutOfOrder
            | IncorrectKind::GrammarRejected
            | IncorrectKind::InvalidEntityId
            | IncorrectKind::UnknownBasis => SqlState("08P01"),
            IncorrectKind::TransactionCharacteristicsFixed => SqlState("25001"),
            IncorrectKind::NumericValueOutOfRange => SqlState("22003"),
            IncorrectKind::UnindexedTx => SqlState("0B000"),
            IncorrectKind::InvalidArgText => SqlState("22P02"),
            IncorrectKind::InvalidArgBinary => SqlState("22P03"),
            IncorrectKind::LimitExceeded(LimitKind::MemoryBudget) => SqlState("XX000"),
            IncorrectKind::LimitExceeded(LimitKind::Configuration) => SqlState("53400"),
            IncorrectKind::LimitExceeded(
                LimitKind::Program
                | LimitKind::MessageSize
                | LimitKind::RequestSize
                | LimitKind::QuerySpill
                | LimitKind::BatchSize
                | LimitKind::KeySize
                | LimitKind::RowCount,
            ) => SqlState("54000"),
        },
        Kind::Unsupported => SqlState("0A000"),
        Kind::NotFound(leaf) => match leaf {
            NotFoundKind::Database => SqlState("3D000"),
            NotFoundKind::Table => SqlState("42P01"),
            NotFoundKind::NotFound | NotFoundKind::MissingObject => SqlState("XX000"),
        },
        Kind::Forbidden(leaf) => match leaf {
            ForbiddenKind::NoMatchingRule => SqlState("28000"),
            ForbiddenKind::AuthenticationFailed => SqlState("28P01"),
            ForbiddenKind::PermissionDenied => SqlState("42501"),
        },
        Kind::Conflict(leaf) => match leaf {
            ConflictKind::SerializationFailure
            | ConflictKind::OptimisticConflict
            | ConflictKind::ReadExpired
            | ConflictKind::KeyConflict => SqlState("40001"),
            ConflictKind::AssertFailed => SqlState("P0004"),
            ConflictKind::PreparedQueryOutOfDate => SqlState("0A000"),
            ConflictKind::Conflict | ConflictKind::Suspended | ConflictKind::HeadMoved | ConflictKind::CutUndone => {
                SqlState("XX000")
            }
        },
        Kind::Busy(leaf) => match leaf {
            BusyKind::ErasurePending => SqlState("40001"),
            BusyKind::Busy | BusyKind::Overloaded | BusyKind::ResourceExhausted | BusyKind::BasisAhead => {
                SqlState("XX000")
            }
        },
        Kind::Unavailable(leaf) => match leaf {
            UnavailableKind::ReadRestartsExhausted => SqlState("40001"),
            UnavailableKind::Unavailable
            | UnavailableKind::Stopping
            | UnavailableKind::PeerIo
            | UnavailableKind::TerminalUnsealed => SqlState("XX000"),
        },
        Kind::Interrupted(leaf) => match leaf {
            InterruptedKind::Cancelled => SqlState("57014"),
            InterruptedKind::DeadlineExceeded => SqlState("57014"),
            InterruptedKind::CompletionUnknown => SqlState("40003"),
        },
        Kind::Fault(FaultKind::Internal | FaultKind::CorruptObject) => SqlState("XX000"),
        Kind::Route(route) => match route {
            RouteRefusal::Gone { .. } => SqlState("3D000"),
            RouteRefusal::NotHere { .. } | RouteRefusal::WriterClosing | RouteRefusal::NoWriter => SqlState("57P01"),
        },
    }
}

/// Whether `kind` represents an internal/uncaught failure that should be logged when rendered.
pub const fn is_uncaught(kind: &Kind) -> bool {
    matches!(
        kind,
        Kind::Fault(_)
            | Kind::Unavailable(
                UnavailableKind::Unavailable
                    | UnavailableKind::Stopping
                    | UnavailableKind::PeerIo
                    | UnavailableKind::TerminalUnsealed
            )
            | Kind::Busy(BusyKind::Busy | BusyKind::Overloaded | BusyKind::ResourceExhausted | BusyKind::BasisAhead)
            | Kind::NotFound(NotFoundKind::NotFound | NotFoundKind::MissingObject)
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn interrupted_and_transaction_characteristic_leaves_map_to_distinct_sqlstates() {
        assert_eq!(sqlstate(&Kind::Interrupted(InterruptedKind::Cancelled)), SqlState("57014"));
        assert_eq!(sqlstate(&Kind::Interrupted(InterruptedKind::DeadlineExceeded)), SqlState("57014"));
        assert_eq!(sqlstate(&Kind::Interrupted(InterruptedKind::CompletionUnknown)), SqlState("40003"));
        assert_eq!(sqlstate(&Kind::Incorrect(IncorrectKind::TransactionCharacteristicsFixed)), SqlState("25001"));
    }

    #[test]
    fn auth_route_conflict_and_limit_leaves_map_exhaustively() {
        assert_eq!(sqlstate(&Kind::Forbidden(ForbiddenKind::NoMatchingRule)), SqlState("28000"));
        assert_eq!(sqlstate(&Kind::Forbidden(ForbiddenKind::AuthenticationFailed)), SqlState("28P01"));
        assert_eq!(sqlstate(&Kind::Forbidden(ForbiddenKind::PermissionDenied)), SqlState("42501"));
        assert_eq!(sqlstate(&Kind::NotFound(NotFoundKind::Database)), SqlState("3D000"));
        assert_eq!(sqlstate(&Kind::Conflict(ConflictKind::SerializationFailure)), SqlState("40001"));
        assert_eq!(sqlstate(&Kind::Conflict(ConflictKind::AssertFailed)), SqlState("P0004"));
        assert_eq!(sqlstate(&Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Configuration))), SqlState("53400"));
        assert_eq!(sqlstate(&Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program))), SqlState("54000"));
        assert_eq!(sqlstate(&Kind::Incorrect(IncorrectKind::NumericValueOutOfRange)), SqlState("22003"));
        assert_eq!(sqlstate(&Kind::Route(RouteRefusal::Gone { rescope: None })), SqlState("3D000"));
        assert_eq!(sqlstate(&Kind::Route(RouteRefusal::NotHere { redirect: None })), SqlState("57P01"));
        assert_eq!(sqlstate(&Kind::Route(RouteRefusal::WriterClosing)), SqlState("57P01"));
    }
}
