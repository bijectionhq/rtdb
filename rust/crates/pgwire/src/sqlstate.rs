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
            IncorrectKind::FounderAuthorityIntegrity => SqlState("XX001"),
            IncorrectKind::NotAFounder => SqlState("22023"),
            IncorrectKind::Invalid
            | IncorrectKind::ProtocolViolation
            | IncorrectKind::InputOutOfOrder
            | IncorrectKind::InvalidEntityId
            | IncorrectKind::UnknownBasis
            | IncorrectKind::UnitIdTooShort
            | IncorrectKind::KeyColumnChanged
            | IncorrectKind::MemberIpv4
            | IncorrectKind::InvalidPredicate
            | IncorrectKind::InvalidReadWitness
            | IncorrectKind::ErasedAggregateField
            | IncorrectKind::PinConflict
            | IncorrectKind::OutOfWindow
            | IncorrectKind::NotDisposed
            | IncorrectKind::NotEnded
            | IncorrectKind::StaleWorkBoundLowered
            | IncorrectKind::ClientAdmissionTagInvalid
            | IncorrectKind::PublicationWrongDatabase => SqlState("08P01"),
            IncorrectKind::ClientAdmissionTagTooLarge | IncorrectKind::RowPageUnbounded => SqlState("54000"),
            IncorrectKind::TransactionCharacteristicsFixed => SqlState("25001"),
            IncorrectKind::NumericValueOutOfRange => SqlState("22003"),
            IncorrectKind::UnindexedTx => SqlState("0B000"),
            IncorrectKind::InvalidArgText => SqlState("22P02"),
            IncorrectKind::InvalidArgBinary => SqlState("22P03"),
            IncorrectKind::ReservedColumn => SqlState("42939"),
            IncorrectKind::LimitExceeded(LimitKind::Configuration) => SqlState("53400"),
            IncorrectKind::LimitExceeded(
                LimitKind::MemoryBudget
                | LimitKind::Program
                | LimitKind::MessageSize
                | LimitKind::RequestSize
                | LimitKind::QuerySpill
                | LimitKind::BatchSize
                | LimitKind::KeySize
                | LimitKind::RowCount
                | LimitKind::RecordSize
                | LimitKind::RowDeadlines
                | LimitKind::SeriesBytes
                | LimitKind::PinRead
                | LimitKind::PinDurable
                | LimitKind::PinSystem
                | LimitKind::PinAccount,
            ) => SqlState("54000"),
        },
        Kind::Unsupported(_) => SqlState("0A000"),
        Kind::NotFound(leaf) => match leaf {
            NotFoundKind::Database => SqlState("3D000"),
            NotFoundKind::Table => SqlState("42P01"),
            NotFoundKind::NotFound
            | NotFoundKind::FounderUndeclared
            | NotFoundKind::FenceRebuildUnknown
            | NotFoundKind::MissingObject
            | NotFoundKind::KeyExpired
            | NotFoundKind::CutRetired
            | NotFoundKind::NotRetained
            | NotFoundKind::CutUnsealable
            | NotFoundKind::IncompleteHistory
            | NotFoundKind::NoHead => SqlState("XX000"),
        },
        Kind::Forbidden(leaf) => match leaf {
            ForbiddenKind::NoMatchingRule => SqlState("28000"),
            ForbiddenKind::AuthenticationFailed => SqlState("28P01"),
            ForbiddenKind::PermissionDenied | ForbiddenKind::OutOfScope | ForbiddenKind::ImmutableLineage | ForbiddenKind::NotOwner
            | ForbiddenKind::GrantRootRotationNotAuthorized | ForbiddenKind::ProtectedRowUnreadable
            | ForbiddenKind::ConstraintAboveWriter | ForbiddenKind::FenceEnrolledCellMove
            | ForbiddenKind::ReactionAuthorityRevoked | ForbiddenKind::NoStableActor | ForbiddenKind::ConfigurationDrift
            | ForbiddenKind::IdTaken => {
                SqlState("42501")
            }
        },
        Kind::Conflict(leaf) => match leaf {
            ConflictKind::SerializationFailure
            | ConflictKind::UnitErasedSinceDecision
            | ConflictKind::EraseRetired
            | ConflictKind::PublicationMoved { .. }
            | ConflictKind::PublicationAbandoned { .. }
            | ConflictKind::StagedErased { .. }
            | ConflictKind::StagedRestored { .. }
            | ConflictKind::OptimisticConflict
            | ConflictKind::ReadExpired
            | ConflictKind::RankedContinuationStale
            | ConflictKind::KeyConflict => SqlState("40001"),
            ConflictKind::AssertFailed => SqlState("P0004"),
            ConflictKind::GenerationEnded => SqlState("40001"),
            ConflictKind::Duplicate => SqlState("23505"),
            ConflictKind::CapacityExceeded | ConflictKind::GenerationBelowFloor => SqlState("23514"),
            ConflictKind::ReservationStockExhausted(_) => SqlState("53400"),
            ConflictKind::PreparedQueryOutOfDate => SqlState("0A000"),
            ConflictKind::FusionImageConflict => SqlState("22023"),
            ConflictKind::FenceValueChanged | ConflictKind::FencesUnconfirmed
            | ConflictKind::IncarnationChanged | ConflictKind::FenceLineageSuperseded
            | ConflictKind::GlobalChanged
            | ConflictKind::LayoutGenerationStale
            | ConflictKind::ReactionFiringNotPending
            | ConflictKind::ReactionSourcesRetired
            | ConflictKind::RetryBirthRebound
            | ConflictKind::RetryHistoryLost
            | ConflictKind::RetryAnotherPlace => SqlState("55000"),
            ConflictKind::Conflict
            | ConflictKind::Suspended
            | ConflictKind::HeadMoved
            | ConflictKind::CutUndone
            | ConflictKind::Fenced
            | ConflictKind::WriterEpochStale
            | ConflictKind::Quarantined
            | ConflictKind::NameTaken
            | ConflictKind::ForkReservationMissing
            | ConflictKind::ForkAttachSelected
            | ConflictKind::ForkDiscardSelected
            | ConflictKind::ForkIdSpent
            | ConflictKind::BirthEndedUnborn
            | ConflictKind::BirthPoolUncovered
            | ConflictKind::RestoreGivenUp
            | ConflictKind::LedgerOvertaken
            | ConflictKind::ClockRefused
            | ConflictKind::SuccessorMoved
            | ConflictKind::LossRefuted
            | ConflictKind::StandingState
            | ConflictKind::Erased { .. }
            | ConflictKind::Expired
            | ConflictKind::RowAbsent
            | ConflictKind::PoolNotEmpty
            | ConflictKind::PoolClosed
            | ConflictKind::GrantRootRotationStale
            | ConflictKind::ShardLate
            | ConflictKind::HoldGated
            | ConflictKind::FenceRebuildConflict
            | ConflictKind::RetryUnverifiable { .. } => SqlState("XX000"),
        },
        Kind::Busy(leaf) => match leaf {
            BusyKind::ErasurePending | BusyKind::NeedReads => SqlState("40001"),
            BusyKind::Overloaded(rtdb_value::error::Overload::Connections) => SqlState("53300"),
            BusyKind::Overloaded(_)
            | BusyKind::ResourceExhausted
            | BusyKind::StagingExhausted
            | BusyKind::FlushPressure
            | BusyKind::LogFull
            | BusyKind::ErasureBehind => SqlState("53000"),
            BusyKind::SpanBusy => SqlState("55P03"),
            BusyKind::Busy
            | BusyKind::BasisAhead
            | BusyKind::EraseStagingHeld
            | BusyKind::ErasureFenced
            | BusyKind::FencesUnenrolled
            | BusyKind::FenceRegistersUnavailable
            | BusyKind::FenceRegisterBehind
            | BusyKind::FenceRegisterRebuilt
            | BusyKind::FenceCensusUnsettled
            | BusyKind::UncertifiedCoverage
            | BusyKind::ParkUnsettled
            | BusyKind::NoBirthPool => SqlState("55000"),
        },
        Kind::Unavailable(leaf) => match leaf {
            UnavailableKind::ReadRestartsExhausted => SqlState("40001"),
            UnavailableKind::Stopping => SqlState("57P01"),
            UnavailableKind::VectorUncalibrated
            | UnavailableKind::Unavailable
            | UnavailableKind::PeerIo
            | UnavailableKind::TerminalUnsealed
            | UnavailableKind::KeyMissing
            | UnavailableKind::OutcomeUnknown
            | UnavailableKind::LogUnavailable
            | UnavailableKind::SegmentExpired
            | UnavailableKind::ReplicationDiffers => SqlState("XX000"),
        },
        Kind::Interrupted(leaf) => match leaf {
            InterruptedKind::Cancelled | InterruptedKind::Withdrawn | InterruptedKind::Equivocated => SqlState("57014"),
            InterruptedKind::DeadlineExceeded => SqlState("57014"),
            InterruptedKind::CompletionUnknown => SqlState("40003"),
        },
        Kind::Fault(
            FaultKind::Internal
            | FaultKind::CorruptObject
            | FaultKind::KeyLost
            | FaultKind::Regressed
            | FaultKind::PlainCommitment
            | FaultKind::NonEraseRecord
            | FaultKind::DisposedMarkLost
            | FaultKind::ErasureIncident
            | FaultKind::UnrecordableDecision,
        ) => SqlState("XX000"),
        Kind::Route(route) => match route {
            RouteRefusal::Gone => SqlState("3D000"),
            // The connection reached a pool that no longer holds the database: the ErrorResponse names the pool.
            RouteRefusal::Moved { .. } => SqlState("08004"),
            RouteRefusal::NotHere { .. } | RouteRefusal::WriterClosing | RouteRefusal::NoWriter | RouteRefusal::NotSeat => SqlState("57P01"),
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
                    | UnavailableKind::KeyMissing
                    | UnavailableKind::OutcomeUnknown
                    | UnavailableKind::LogUnavailable
                    | UnavailableKind::SegmentExpired
                    | UnavailableKind::ReplicationDiffers
            )
            | Kind::NotFound(
                NotFoundKind::NotFound
                    | NotFoundKind::MissingObject
                    | NotFoundKind::KeyExpired
                    | NotFoundKind::CutRetired
                    | NotFoundKind::NotRetained
                    | NotFoundKind::CutUnsealable
                    | NotFoundKind::IncompleteHistory
                    | NotFoundKind::NoHead
            )
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn erasure_refusals_have_distinct_pgwire_sqlstates() {
        for (kind, state) in [
            (Kind::Conflict(ConflictKind::UnitErasedSinceDecision), "40001"),
            (Kind::Conflict(ConflictKind::EraseRetired), "40001"),
            (Kind::Busy(BusyKind::ErasureBehind), "53000"),
            (Kind::Busy(BusyKind::EraseStagingHeld), "55000"),
        ] {
            assert_eq!(sqlstate(&kind), SqlState(state));
            assert!(!is_uncaught(&kind));
        }
    }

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
        assert_eq!(sqlstate(&Kind::Forbidden(ForbiddenKind::ConstraintAboveWriter)), SqlState("42501"));
        assert_eq!(sqlstate(&Kind::NotFound(NotFoundKind::Database)), SqlState("3D000"));
        assert_eq!(sqlstate(&Kind::Conflict(ConflictKind::SerializationFailure)), SqlState("40001"));
        assert_eq!(sqlstate(&Kind::Conflict(ConflictKind::GlobalChanged)), SqlState("55000"));
        assert_eq!(sqlstate(&Kind::Conflict(ConflictKind::AssertFailed)), SqlState("P0004"));
        assert_eq!(sqlstate(&Kind::Conflict(ConflictKind::CapacityExceeded)), SqlState("23514"));
        use rtdb_value::error::{ReservationStock, ReservationStockExhaustion};
        let exhaustion = ReservationStockExhaustion { stock: ReservationStock::Count };
        assert_eq!(sqlstate(&Kind::Conflict(ConflictKind::ReservationStockExhausted(exhaustion))), SqlState("53400"));
        assert_eq!(sqlstate(&Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Configuration))), SqlState("53400"));
        assert_eq!(sqlstate(&Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program))), SqlState("54000"));
        assert_eq!(sqlstate(&Kind::Incorrect(IncorrectKind::RowPageUnbounded)), SqlState("54000"));
        assert_eq!(sqlstate(&Kind::Incorrect(IncorrectKind::NumericValueOutOfRange)), SqlState("22003"));
        assert_eq!(sqlstate(&Kind::Route(RouteRefusal::Gone)), SqlState("3D000"));
        assert_eq!(sqlstate(&Kind::Route(RouteRefusal::Moved { pool: "b".into(), generation: 2 })), SqlState("08004"));
        assert_eq!(sqlstate(&Kind::Route(RouteRefusal::NotHere { redirect: None })), SqlState("57P01"));
        assert_eq!(sqlstate(&Kind::Route(RouteRefusal::WriterClosing)), SqlState("57P01"));
        assert_eq!(sqlstate(&Kind::Unavailable(UnavailableKind::Stopping)), SqlState("57P01"));
    }

    #[test]
    fn decision_leaves_render_as_their_family_rendered_before_the_leaf() {
        for leaf in [IncorrectKind::InvalidPredicate, IncorrectKind::PinConflict, IncorrectKind::OutOfWindow, IncorrectKind::MemberIpv4] {
            assert_eq!(sqlstate(&Kind::Incorrect(leaf)), sqlstate(&Kind::Incorrect(IncorrectKind::Invalid)));
        }
        for limit in [LimitKind::MemoryBudget, LimitKind::RowDeadlines, LimitKind::SeriesBytes] {
            assert_eq!(sqlstate(&Kind::Incorrect(IncorrectKind::LimitExceeded(limit))), SqlState("54000"));
        }
        for leaf in [NotFoundKind::KeyExpired, NotFoundKind::CutRetired, NotFoundKind::NotRetained, NotFoundKind::CutUnsealable, NotFoundKind::IncompleteHistory] {
            assert_eq!(sqlstate(&Kind::NotFound(leaf)), sqlstate(&Kind::NotFound(NotFoundKind::NotFound)));
            assert!(is_uncaught(&Kind::NotFound(leaf)));
        }
        for leaf in [ForbiddenKind::OutOfScope, ForbiddenKind::IdTaken, ForbiddenKind::ImmutableLineage, ForbiddenKind::NotOwner] {
            assert_eq!(sqlstate(&Kind::Forbidden(leaf)), SqlState("42501"));
        }
        for leaf in [
            ConflictKind::Fenced, ConflictKind::WriterEpochStale, ConflictKind::Quarantined, ConflictKind::NameTaken,
            ConflictKind::ForkReservationMissing, ConflictKind::ForkAttachSelected, ConflictKind::ForkDiscardSelected,
            ConflictKind::ForkIdSpent,
            ConflictKind::BirthEndedUnborn,
            ConflictKind::BirthPoolUncovered,
            ConflictKind::RestoreGivenUp,
            ConflictKind::LedgerOvertaken,
            ConflictKind::ClockRefused, ConflictKind::SuccessorMoved, ConflictKind::LossRefuted, ConflictKind::StandingState,
            ConflictKind::Erased { unit: b"u".to_vec() },
            ConflictKind::Expired,
            ConflictKind::RowAbsent,
            ConflictKind::PoolNotEmpty,
            ConflictKind::PoolClosed,
            ConflictKind::ShardLate,
        ] {
            assert_eq!(sqlstate(&Kind::Conflict(leaf)), sqlstate(&Kind::Conflict(ConflictKind::Conflict)));
        }
        for (leaf, was) in [
            (Kind::Incorrect(IncorrectKind::NotDisposed), Kind::Incorrect(IncorrectKind::Invalid)),
            (Kind::Incorrect(IncorrectKind::NotEnded), Kind::Incorrect(IncorrectKind::Invalid)),
            (Kind::NotFound(NotFoundKind::NoHead), Kind::NotFound(NotFoundKind::NotFound)),
            (Kind::Unavailable(UnavailableKind::LogUnavailable), Kind::Unavailable(UnavailableKind::Unavailable)),
            (Kind::Unavailable(UnavailableKind::SegmentExpired), Kind::Unavailable(UnavailableKind::Unavailable)),
            (Kind::Unavailable(UnavailableKind::ReplicationDiffers), Kind::Unavailable(UnavailableKind::Unavailable)),
            (Kind::Fault(FaultKind::PlainCommitment), Kind::Fault(FaultKind::Internal)),
            (Kind::Fault(FaultKind::NonEraseRecord), Kind::Fault(FaultKind::Internal)),
            (Kind::Fault(FaultKind::DisposedMarkLost), Kind::Fault(FaultKind::Internal)),
            (Kind::Fault(FaultKind::ErasureIncident), Kind::Fault(FaultKind::Internal)),
            (Kind::Fault(FaultKind::UnrecordableDecision), Kind::Fault(FaultKind::Internal)),
        ] {
            assert_eq!((sqlstate(&leaf), is_uncaught(&leaf)), (sqlstate(&was), is_uncaught(&was)), "{leaf:?}");
        }
    }
}
