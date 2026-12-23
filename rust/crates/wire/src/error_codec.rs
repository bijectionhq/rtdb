//! Single construction and decode point for `rtdb.error.v1.Error` (Pass N §3.2 & DEVIATIONS Amendment 9).

use std::time::Duration;

use prost::Message;
use rtdb_value::error::{
    Anomaly, BusyKind, ConflictKind, FaultKind, ForbiddenKind, IncorrectKind,
    InterruptedKind, Kind, LimitKind as NativeLimit, NotFoundKind, OutcomeEffect as NativeEffect,
    Overload, PublicationMoveCause, ReservationStock, ReservationStockExhaustion, Remedy as NativeRemedy, Repeat as NativeRepeat, RouteRefusal as NativeRoute, UnavailableKind, UnsupportedKind,
};

use crate::error::v1::{
    Error, ErrorDiagnostics, ErrorKind, LimitKind as WireLimit, OutcomeEffect as WireEffect,
    OverloadDimension as WireOverload, Remedy as WireRemedy, ReservationStockExhausted, StagingRelease, remedy,
    reservation_stock_exhausted::Stock as WireReservationStock,
    Moved as WireMoved, PublicationMovedCause as WirePublicationMoveCause, RouteRefusal as WireRoute, route_refusal::Refusal as WireRouteOneof,
};

pub fn wire_kind(kind: &Kind) -> ErrorKind {
    match kind {
        Kind::Incorrect(IncorrectKind::Invalid) => ErrorKind::IncorrectInvalid,
        Kind::Incorrect(IncorrectKind::ProtocolViolation) => ErrorKind::IncorrectProtocolViolation,
        Kind::Incorrect(IncorrectKind::TransactionCharacteristicsFixed) => {
            ErrorKind::IncorrectTransactionCharacteristicsFixed
        }
        Kind::Incorrect(IncorrectKind::NumericValueOutOfRange) => {
            ErrorKind::IncorrectNumericValueOutOfRange
        }
        Kind::Incorrect(IncorrectKind::InputOutOfOrder) => ErrorKind::IncorrectInputOutOfOrder,
        Kind::Incorrect(IncorrectKind::InvalidEntityId) => ErrorKind::IncorrectInvalidEntityId,
        Kind::Incorrect(IncorrectKind::UnindexedTx) => ErrorKind::IncorrectUnindexedTx,
        Kind::Incorrect(IncorrectKind::InvalidArgText) => ErrorKind::IncorrectInvalidArgText,
        Kind::Incorrect(IncorrectKind::InvalidArgBinary) => ErrorKind::IncorrectInvalidArgBinary,
        Kind::Incorrect(IncorrectKind::UnknownBasis) => ErrorKind::IncorrectUnknownBasis,
        Kind::Incorrect(IncorrectKind::LimitExceeded(_)) => ErrorKind::IncorrectLimitExceeded,
        Kind::Incorrect(IncorrectKind::UnitIdTooShort) => ErrorKind::IncorrectUnitIdTooShort,
        Kind::Incorrect(IncorrectKind::InvalidPredicate) => ErrorKind::IncorrectInvalidPredicate,
        Kind::Incorrect(IncorrectKind::InvalidReadWitness) => ErrorKind::IncorrectInvalidReadWitness,
        Kind::Incorrect(IncorrectKind::ErasedAggregateField) => ErrorKind::IncorrectErasedAggregateField,
        Kind::Incorrect(IncorrectKind::PinConflict) => ErrorKind::IncorrectPinConflict,
        Kind::Incorrect(IncorrectKind::OutOfWindow) => ErrorKind::IncorrectOutOfWindow,
        Kind::Incorrect(IncorrectKind::StaleWorkBoundLowered) => ErrorKind::IncorrectStaleWorkBoundLowered,
        Kind::Incorrect(IncorrectKind::FounderAuthorityIntegrity) => ErrorKind::IncorrectFounderAuthorityIntegrity,
        Kind::Incorrect(IncorrectKind::NotAFounder) => ErrorKind::IncorrectNotAFounder,
        Kind::NotFound(NotFoundKind::FounderUndeclared) => ErrorKind::NotFoundFounderUndeclared,
        Kind::NotFound(NotFoundKind::FenceRebuildUnknown) => ErrorKind::NotFoundFenceRebuildUnknown,
        Kind::Unsupported(UnsupportedKind::Unsupported) => ErrorKind::Unsupported,
        Kind::Unsupported(UnsupportedKind::ReservationDisabled) => ErrorKind::UnsupportedReservationDisabled,
        Kind::Unsupported(UnsupportedKind::BehindSchema) => ErrorKind::UnsupportedBehindSchema,
        Kind::NotFound(NotFoundKind::NotFound) => ErrorKind::NotFound,
        Kind::NotFound(NotFoundKind::Database) => ErrorKind::NotFoundDatabase,
        Kind::NotFound(NotFoundKind::Table) => ErrorKind::NotFoundTable,
        Kind::NotFound(NotFoundKind::MissingObject) => ErrorKind::NotFoundMissingObject,
        Kind::NotFound(NotFoundKind::KeyExpired) => ErrorKind::NotFoundKeyExpired,
        Kind::NotFound(NotFoundKind::CutRetired) => ErrorKind::NotFoundCutRetired,
        Kind::NotFound(NotFoundKind::NotRetained) => ErrorKind::NotFoundNotRetained,
        Kind::NotFound(NotFoundKind::CutUnsealable) => ErrorKind::NotFoundCutUnsealable,
        Kind::NotFound(NotFoundKind::IncompleteHistory) => ErrorKind::NotFoundIncompleteHistory,
        Kind::Forbidden(ForbiddenKind::PermissionDenied) => ErrorKind::ForbiddenPermissionDenied,
        Kind::Forbidden(ForbiddenKind::AuthenticationFailed) => {
            ErrorKind::ForbiddenAuthenticationFailed
        }
        Kind::Forbidden(ForbiddenKind::NoMatchingRule) => ErrorKind::ForbiddenNoMatchingRule,
        Kind::Forbidden(ForbiddenKind::OutOfScope) => ErrorKind::ForbiddenOutOfScope,
        Kind::Forbidden(ForbiddenKind::IdTaken) => ErrorKind::ForbiddenIdTaken,
        Kind::Forbidden(ForbiddenKind::LedgerClass) => ErrorKind::ForbiddenLedgerClass,
        Kind::Forbidden(ForbiddenKind::NotOwner) => ErrorKind::ForbiddenNotOwner,
        Kind::Forbidden(ForbiddenKind::GrantRootRotationNotAuthorized) => ErrorKind::ForbiddenGrantRootRotationNotAuthorized,
        Kind::Forbidden(ForbiddenKind::ProtectedRowUnreadable) => ErrorKind::ForbiddenProtectedRowUnreadable,
        Kind::Forbidden(ForbiddenKind::ConstraintAboveWriter) => ErrorKind::ForbiddenConstraintAboveWriter,
        Kind::Conflict(ConflictKind::Conflict) => ErrorKind::Conflict,
        Kind::Conflict(ConflictKind::OptimisticConflict) => ErrorKind::ConflictOptimistic,
        Kind::Conflict(ConflictKind::SerializationFailure) => {
            ErrorKind::ConflictSerializationFailure
        }
        Kind::Conflict(ConflictKind::AssertFailed) => ErrorKind::ConflictAssertFailed,
        Kind::Conflict(ConflictKind::PreparedQueryOutOfDate) => {
            ErrorKind::ConflictPreparedQueryOutOfDate
        }
        Kind::Incorrect(IncorrectKind::KeyColumnChanged) => ErrorKind::IncorrectKeyColumnChanged,
        Kind::Incorrect(IncorrectKind::ReservedColumn) => ErrorKind::IncorrectReservedColumn,
        Kind::Incorrect(IncorrectKind::PublicationWrongDatabase) => ErrorKind::IncorrectPublicationWrongDatabase,
        Kind::Incorrect(IncorrectKind::MemberIpv4) => ErrorKind::IncorrectMemberIpv4,
        Kind::Conflict(ConflictKind::RankedContinuationStale) => ErrorKind::ConflictRankedContinuationStale,
        Kind::Conflict(ConflictKind::FusionImageConflict) => ErrorKind::ConflictFusionImage,
        Kind::Conflict(ConflictKind::ReadExpired) => ErrorKind::ConflictReadExpired,
        Kind::Conflict(ConflictKind::KeyConflict) => ErrorKind::ConflictKeyConflict,
        Kind::Conflict(ConflictKind::Suspended) => ErrorKind::ConflictSuspended,
        Kind::Conflict(ConflictKind::HeadMoved) => ErrorKind::ConflictHeadMoved,
        Kind::Conflict(ConflictKind::CutUndone) => ErrorKind::ConflictCutUndone,
        Kind::Conflict(ConflictKind::Fenced) => ErrorKind::ConflictFenced,
        Kind::Conflict(ConflictKind::WriterEpochStale) => ErrorKind::ConflictWriterEpochStale,
        Kind::Conflict(ConflictKind::Quarantined) => ErrorKind::ConflictQuarantined,
        Kind::Conflict(ConflictKind::NameTaken) => ErrorKind::ConflictNameTaken,
        Kind::Conflict(ConflictKind::ForkNeverAdmitted) => ErrorKind::ConflictForkNeverAdmitted,
        Kind::Conflict(ConflictKind::ForkAttachSelected) => ErrorKind::ConflictForkAttachSelected,
        Kind::Conflict(ConflictKind::ForkDiscardSelected) => ErrorKind::ConflictForkDiscardSelected,
        Kind::Conflict(ConflictKind::ForkIdSpent) => ErrorKind::ConflictForkIdSpent,
        Kind::Conflict(ConflictKind::BirthEndedUnborn) => ErrorKind::ConflictBirthEndedUnborn,
        Kind::Conflict(ConflictKind::BirthPoolUncovered) => ErrorKind::ConflictBirthPoolUncovered,
        Kind::Conflict(ConflictKind::RestoreGivenUp) => ErrorKind::ConflictRestoreGivenUp,
        Kind::Busy(BusyKind::Busy) => ErrorKind::Busy,
        Kind::Busy(BusyKind::Overloaded(_)) => ErrorKind::BusyOverloaded,
        Kind::Busy(BusyKind::ResourceExhausted) => ErrorKind::BusyResourceExhausted,
        Kind::Busy(BusyKind::BasisAhead) => ErrorKind::BusyBasisAhead,
        Kind::Busy(BusyKind::ErasurePending) => ErrorKind::BusyErasurePending,
        Kind::Unavailable(UnavailableKind::Unavailable) => ErrorKind::Unavailable,
        Kind::Unavailable(UnavailableKind::VectorUncalibrated) => ErrorKind::UnavailableVectorUncalibrated,
        Kind::Unavailable(UnavailableKind::Stopping) => ErrorKind::UnavailableStopping,
        Kind::Unavailable(UnavailableKind::PeerIo) => ErrorKind::UnavailablePeerIo,
        Kind::Unavailable(UnavailableKind::TerminalUnsealed) => {
            ErrorKind::UnavailableTerminalUnsealed
        }
        Kind::Unavailable(UnavailableKind::ReadRestartsExhausted) => {
            ErrorKind::UnavailableReadRestartsExhausted
        }
        Kind::Interrupted(InterruptedKind::Cancelled) => ErrorKind::InterruptedCancelled,
        Kind::Interrupted(InterruptedKind::Withdrawn) => ErrorKind::InterruptedWithdrawn,
        Kind::Interrupted(InterruptedKind::DeadlineExceeded) => {
            ErrorKind::InterruptedDeadlineExceeded
        }
        Kind::Interrupted(InterruptedKind::CompletionUnknown) => {
            ErrorKind::InterruptedCompletionUnknown
        }
        Kind::Fault(FaultKind::Internal) => ErrorKind::FaultInternal,
        Kind::Fault(FaultKind::CorruptObject) => ErrorKind::FaultCorruptObject,
        Kind::Fault(FaultKind::KeyLost) => ErrorKind::FaultKeyLost,
        Kind::Fault(FaultKind::Regressed) => ErrorKind::FaultRegressed,
        Kind::Interrupted(InterruptedKind::Equivocated) => ErrorKind::InterruptedEquivocated,
        Kind::Unavailable(UnavailableKind::KeyMissing) => ErrorKind::UnavailableKeyMissing,
        Kind::Unavailable(UnavailableKind::OutcomeUnknown) => ErrorKind::UnavailableOutcomeUnknown,
        Kind::Incorrect(IncorrectKind::NotDisposed) => ErrorKind::IncorrectNotDisposed,
        Kind::Incorrect(IncorrectKind::NotEnded) => ErrorKind::IncorrectNotEnded,
        Kind::NotFound(NotFoundKind::NoHead) => ErrorKind::NotFoundNoHead,
        Kind::Conflict(ConflictKind::ReadFenceAdvanced) => ErrorKind::ConflictReadFenceAdvanced,
        Kind::Conflict(ConflictKind::LedgerOvertaken) => ErrorKind::ConflictLedgerOvertaken,
        Kind::Conflict(ConflictKind::ClockRefused) => ErrorKind::ConflictClockRefused,
        Kind::Conflict(ConflictKind::SuccessorMoved) => ErrorKind::ConflictSuccessorMoved,
        Kind::Conflict(ConflictKind::LossRefuted) => ErrorKind::ConflictLossRefuted,
        Kind::Conflict(ConflictKind::StandingState) => ErrorKind::ConflictStandingState,
        Kind::Conflict(ConflictKind::Erased { .. }) => ErrorKind::ConflictErased,
        Kind::Conflict(ConflictKind::UnitErasedSinceDecision) => ErrorKind::ConflictUnitErasedSinceDecision,
        Kind::Conflict(ConflictKind::EraseRetired) => ErrorKind::ConflictEraseRetired,
        Kind::Conflict(ConflictKind::Expired) => ErrorKind::ConflictExpired,
        Kind::Conflict(ConflictKind::RowAbsent) => ErrorKind::ConflictRowAbsent,
        Kind::Conflict(ConflictKind::GenerationEnded) => ErrorKind::ConflictGenerationEnded,
        Kind::Conflict(ConflictKind::GenerationBelowFloor) => ErrorKind::ConflictGenerationBelowFloor,
        Kind::Conflict(ConflictKind::FenceValueChanged) => ErrorKind::ConflictFenceValueChanged,
        Kind::Conflict(ConflictKind::FencesUnconfirmed) => ErrorKind::ConflictFencesUnconfirmed,
        Kind::Busy(BusyKind::FencesUnenrolled) => ErrorKind::BusyFencesUnenrolled,
        Kind::Conflict(ConflictKind::IncarnationChanged) => ErrorKind::ConflictIncarnationChanged,
        Kind::Conflict(ConflictKind::FenceLineageSuperseded) => ErrorKind::ConflictFenceLineageSuperseded,
        Kind::Busy(BusyKind::FenceRegistersUnavailable) => ErrorKind::BusyFenceRegistersUnavailable,
        Kind::Busy(BusyKind::FenceRegisterBehind) => ErrorKind::BusyFenceRegisterBehind,
        Kind::Busy(BusyKind::FenceRegisterRebuilt) => ErrorKind::BusyFenceRegisterRebuilt,
        Kind::Busy(BusyKind::SpanBusy) => ErrorKind::BusySpan,
        Kind::Busy(BusyKind::NoBirthPool) => ErrorKind::BusyNoBirthPool,
        Kind::Busy(BusyKind::FenceCensusUnsettled) => ErrorKind::BusyFenceCensusUnsettled,
        Kind::Forbidden(ForbiddenKind::FenceEnrolledCellMove) => ErrorKind::ForbiddenFenceEnrolledCellMove,
        Kind::Conflict(ConflictKind::Duplicate) => ErrorKind::ConflictDuplicate,
        Kind::Conflict(ConflictKind::CapacityExceeded) => ErrorKind::ConflictCapacityExceeded,
        Kind::Conflict(ConflictKind::ReservationStockExhausted(_)) => ErrorKind::ConflictReservationStockExhausted,
        Kind::Conflict(ConflictKind::PublicationMoved { .. }) => ErrorKind::ConflictPublicationMoved,
        Kind::Conflict(ConflictKind::PublicationAbandoned { .. }) => ErrorKind::ConflictPublicationAbandoned,
        Kind::Conflict(ConflictKind::StagedErased { .. }) => ErrorKind::ConflictStagedErased,
        Kind::Conflict(ConflictKind::StagedRestored { .. }) => ErrorKind::ConflictStagedRestored,
        Kind::Conflict(ConflictKind::RetryUnverifiable { .. }) => ErrorKind::ConflictRetryUnverifiable,
        Kind::Incorrect(IncorrectKind::ClientAdmissionTagInvalid) => ErrorKind::IncorrectClientAdmissionTagInvalid,
        Kind::Incorrect(IncorrectKind::ClientAdmissionTagTooLarge) => ErrorKind::IncorrectClientAdmissionTagTooLarge,
        Kind::Conflict(ConflictKind::RetryBirthRebound) => ErrorKind::ConflictRetryBirthRebound,
        Kind::Conflict(ConflictKind::RetryHistoryLost) => ErrorKind::ConflictRetryHistoryLost,
        Kind::Conflict(ConflictKind::RetryAnotherPlace) => ErrorKind::ConflictRetryAnotherPlace,
        Kind::Forbidden(ForbiddenKind::ReactionAuthorityRevoked) => ErrorKind::ForbiddenReactionAuthorityRevoked,
        Kind::Forbidden(ForbiddenKind::NoStableActor) => ErrorKind::ForbiddenNoStableActor,
        Kind::Forbidden(ForbiddenKind::ConfigurationDrift) => ErrorKind::ForbiddenConfigurationDrift,
        Kind::Busy(BusyKind::StagingExhausted) => ErrorKind::BusyStagingExhausted,
        Kind::Busy(BusyKind::ErasureBehind) => ErrorKind::BusyErasureBehind,
        Kind::Busy(BusyKind::EraseStagingHeld) => ErrorKind::BusyEraseStagingHeld,
        Kind::Busy(BusyKind::ErasureFenced) => ErrorKind::BusyErasureFenced,
        Kind::Conflict(ConflictKind::PoolNotEmpty) => ErrorKind::ConflictPoolNotEmpty,
        Kind::Conflict(ConflictKind::PoolClosed) => ErrorKind::ConflictPoolClosed,
        Kind::Conflict(ConflictKind::GrantRootRotationStale) => ErrorKind::ConflictGrantRootRotationStale,
        Kind::Conflict(ConflictKind::ShardLate) => ErrorKind::ConflictShardLate,
        Kind::Conflict(ConflictKind::HoldGated) => ErrorKind::ConflictHoldGated,
        Kind::Conflict(ConflictKind::FenceRebuildConflict) => ErrorKind::ConflictFenceRebuildConflict,
        Kind::Conflict(ConflictKind::LayoutGenerationStale) => ErrorKind::ConflictLayoutGenerationStale,
        Kind::Conflict(ConflictKind::ReactionFiringNotPending) => ErrorKind::ConflictReactionFiringNotPending,
        Kind::Conflict(ConflictKind::ReactionSourcesRetired) => ErrorKind::ConflictReactionSourcesRetired,
        Kind::Conflict(ConflictKind::GlobalChanged) => ErrorKind::ConflictGlobalChanged,
        Kind::Busy(BusyKind::FlushPressure) => ErrorKind::BusyFlushPressure,
        Kind::Busy(BusyKind::LogFull) => ErrorKind::BusyLogFull,
        Kind::Busy(BusyKind::NeedReads) => ErrorKind::BusyNeedReads,
        Kind::Busy(BusyKind::UncertifiedCoverage) => ErrorKind::BusyUncertifiedCoverage,
        Kind::Busy(BusyKind::ParkUnsettled) => ErrorKind::BusyParkUnsettled,
        Kind::Unavailable(UnavailableKind::LogUnavailable) => ErrorKind::UnavailableLogUnavailable,
        Kind::Unavailable(UnavailableKind::SegmentExpired) => ErrorKind::UnavailableSegmentExpired,
        Kind::Fault(FaultKind::PlainCommitment) => ErrorKind::FaultPlainCommitment,
        Kind::Fault(FaultKind::NonEraseRecord) => ErrorKind::FaultNonEraseRecord,
        Kind::Fault(FaultKind::DisposedMarkLost) => ErrorKind::FaultDisposedMarkLost,
        Kind::Fault(FaultKind::ErasureIncident) => ErrorKind::FaultErasureIncident,
        Kind::Fault(FaultKind::UnrecordableDecision) => ErrorKind::FaultUnrecordableDecision,
        Kind::Route(NativeRoute::Gone) => ErrorKind::RouteGone,
        Kind::Route(NativeRoute::Moved { .. }) => ErrorKind::RouteMoved,
        Kind::Route(NativeRoute::NotHere { .. }) => ErrorKind::RouteNotHere,
        Kind::Route(NativeRoute::WriterClosing) => ErrorKind::RouteWriterClosing,
        Kind::Route(NativeRoute::NotSeat) => ErrorKind::RouteNotSeat,
        Kind::Route(NativeRoute::NoWriter) => ErrorKind::RouteNoWriter,
    }
}

pub fn wire_effect(effect: NativeEffect) -> WireEffect {
    match effect {
        NativeEffect::NotApplied => WireEffect::NotApplied,
        NativeEffect::MayHaveApplied => WireEffect::MayHaveApplied,
    }
}

pub fn wire_limit(limit: NativeLimit) -> WireLimit {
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
        NativeLimit::RecordSize => WireLimit::RecordSize,
        NativeLimit::RowDeadlines => WireLimit::RowDeadlines,
        NativeLimit::SeriesBytes => WireLimit::SeriesBytes,
        NativeLimit::PinRead => WireLimit::PinRead,
        NativeLimit::PinDurable => WireLimit::PinDurable,
        NativeLimit::PinSystem => WireLimit::PinSystem,
        NativeLimit::PinAccount => WireLimit::PinAccount,
    }
}

pub fn native_limit(limit: WireLimit) -> Option<NativeLimit> {
    Some(match limit {
        WireLimit::Unspecified => return None,
        WireLimit::MemoryBudget => NativeLimit::MemoryBudget,
        WireLimit::Configuration => NativeLimit::Configuration,
        WireLimit::Program => NativeLimit::Program,
        WireLimit::MessageSize => NativeLimit::MessageSize,
        WireLimit::RequestSize => NativeLimit::RequestSize,
        WireLimit::QuerySpill => NativeLimit::QuerySpill,
        WireLimit::BatchSize => NativeLimit::BatchSize,
        WireLimit::KeySize => NativeLimit::KeySize,
        WireLimit::RowCount => NativeLimit::RowCount,
        WireLimit::RecordSize => NativeLimit::RecordSize,
        WireLimit::RowDeadlines => NativeLimit::RowDeadlines,
        WireLimit::SeriesBytes => NativeLimit::SeriesBytes,
        WireLimit::PinRead => NativeLimit::PinRead,
        WireLimit::PinDurable => NativeLimit::PinDurable,
        WireLimit::PinSystem => NativeLimit::PinSystem,
        WireLimit::PinAccount => NativeLimit::PinAccount,
    })
}

fn wire_route(kind: &Kind) -> Option<WireRoute> {
    let Kind::Route(route) = kind else {
        return None;
    };
    let refusal = match route {
        NativeRoute::Gone => WireRouteOneof::Gone(()),
        NativeRoute::Moved { pool, generation } => WireRouteOneof::Moved(WireMoved {
            pool: pool.clone(),
            route_generation: *generation,
        }),
        NativeRoute::NotHere { redirect } => {
            WireRouteOneof::NotHereRedirect(redirect.clone().unwrap_or_default())
        }
        NativeRoute::WriterClosing => WireRouteOneof::WriterClosing(()),
        NativeRoute::NoWriter => WireRouteOneof::NoWriter(()),
        NativeRoute::NotSeat => WireRouteOneof::NotSeat(()),
    };
    Some(WireRoute {
        refusal: Some(refusal),
    })
}

fn proto_duration(delay: Duration) -> prost_types::Duration {
    prost_types::Duration {
        seconds: i64::try_from(delay.as_secs()).unwrap_or(i64::MAX),
        nanos: delay.subsec_nanos() as i32,
    }
}

fn wire_overload(dimension: Overload) -> WireOverload {
    match dimension {
        Overload::AwakeState => WireOverload::AwakeState,
        Overload::WakesInFlight => WireOverload::WakesInFlight,
        Overload::Forks => WireOverload::Forks,
        Overload::Connections => WireOverload::Connections,
        Overload::ShareStreams => WireOverload::ShareStreams,
        Overload::ShareBytes => WireOverload::ShareBytes,
        Overload::UnpublishedBytes => WireOverload::UnpublishedBytes,
        Overload::CompactionBacklog => WireOverload::CompactionBacklog,
        Overload::IoLane => WireOverload::IoLane,
        Overload::Erase => WireOverload::Erase,
        Overload::Pins => WireOverload::Pins,
        Overload::WatchSessionBytes => WireOverload::WatchSessionBytes,
        Overload::ChangeFeedBytes => WireOverload::ChangeFeedBytes,
    }
}

fn native_overload(dimension: WireOverload) -> Option<Overload> {
    Some(match dimension {
        WireOverload::Unspecified => return None,
        WireOverload::AwakeState => Overload::AwakeState,
        WireOverload::WakesInFlight => Overload::WakesInFlight,
        WireOverload::Forks => Overload::Forks,
        WireOverload::Connections => Overload::Connections,
        WireOverload::ShareStreams => Overload::ShareStreams,
        WireOverload::ShareBytes => Overload::ShareBytes,
        WireOverload::UnpublishedBytes => Overload::UnpublishedBytes,
        WireOverload::CompactionBacklog => Overload::CompactionBacklog,
        WireOverload::IoLane => Overload::IoLane,
        WireOverload::Erase => Overload::Erase,
        WireOverload::Pins => Overload::Pins,
        WireOverload::WatchSessionBytes => Overload::WatchSessionBytes,
        WireOverload::ChangeFeedBytes => Overload::ChangeFeedBytes,
    })
}

fn native_duration(delay: &prost_types::Duration) -> Option<Duration> {
    if delay.seconds < 0 || delay.nanos < 0 || delay.nanos >= 1_000_000_000 {
        return None;
    }
    Some(Duration::new(delay.seconds as u64, delay.nanos as u32))
}

fn wire_reservation_stock(exhaustion: ReservationStockExhaustion) -> ReservationStockExhausted {
    let stock = match exhaustion.stock {
        ReservationStock::Count => WireReservationStock::Count,
        ReservationStock::LeaseTime => WireReservationStock::LeaseTime,
    };
    ReservationStockExhausted { stock: stock.into() }
}

fn native_reservation_stock(wire: &ReservationStockExhausted) -> Option<ReservationStockExhaustion> {
    let stock = match WireReservationStock::try_from(wire.stock).ok()? {
        WireReservationStock::Count => ReservationStock::Count,
        WireReservationStock::LeaseTime => ReservationStock::LeaseTime,
        WireReservationStock::Unspecified => return None,
    };
    Some(ReservationStockExhaustion { stock })
}

fn wire_remedy(remedy: NativeRemedy) -> WireRemedy {
    let told = |cause: remedy::Cause| WireRemedy { cause: cause.into(), ..Default::default() };
    let remedied = match remedy {
        NativeRemedy::PinEndTooEarly { earliest } =>
            WireRemedy { earliest_until_micros: Some(earliest.0), ..told(remedy::Cause::PinEndTooEarly) },
        NativeRemedy::PinSettled => told(remedy::Cause::PinSettled),
        NativeRemedy::PageTokenExpired => told(remedy::Cause::PageTokenExpired),
        NativeRemedy::CutPastHead { greatest } => WireRemedy { greatest_position: greatest, ..told(remedy::Cause::CutPastHead) },
        NativeRemedy::RestorePastHead { greatest } =>
            WireRemedy { greatest_position: Some(greatest), ..told(remedy::Cause::RestorePastHead) },
        NativeRemedy::CutBeforeFloor { floor } => WireRemedy { least_position: Some(floor), ..told(remedy::Cause::CutBeforeFloor) },
        NativeRemedy::HoldDecisionOutdated => told(remedy::Cause::HoldDecisionOutdated),
        NativeRemedy::KeyFromFuture => told(remedy::Cause::KeyFromFuture),
        NativeRemedy::CursorUnusable => told(remedy::Cause::CursorUnusable),
        NativeRemedy::RetentionTooLong { greatest_seconds } =>
            WireRemedy { greatest_retain_seconds: Some(greatest_seconds), ..told(remedy::Cause::RetentionTooLong) },
        NativeRemedy::PredecessorMoved => told(remedy::Cause::PredecessorMoved),
        NativeRemedy::BoundLowered => told(remedy::Cause::BoundLowered),
    };
    let repeat = match remedy.repeat() {
        NativeRepeat::AsItIs => remedy::Repeat::AsItIs,
        NativeRepeat::WithOtherValues => remedy::Repeat::WithOtherValues,
    };
    WireRemedy { repeat: repeat.into(), ..remedied }
}

/// A cause that this node does not know, or one without its value, is no remedy here.
fn native_remedy(wire: &WireRemedy) -> Option<NativeRemedy> {
    use remedy::Cause;
    Some(match Cause::try_from(wire.cause).ok()? {
        Cause::Unspecified => return None,
        Cause::PinEndTooEarly => NativeRemedy::PinEndTooEarly { earliest: rtdb_value::timestamp::Timestamp(wire.earliest_until_micros?) },
        Cause::PinSettled => NativeRemedy::PinSettled,
        Cause::PageTokenExpired => NativeRemedy::PageTokenExpired,
        Cause::CutPastHead => NativeRemedy::CutPastHead { greatest: wire.greatest_position },
        Cause::RestorePastHead => NativeRemedy::RestorePastHead { greatest: wire.greatest_position? },
        Cause::CutBeforeFloor => NativeRemedy::CutBeforeFloor { floor: wire.least_position? },
        Cause::HoldDecisionOutdated => NativeRemedy::HoldDecisionOutdated,
        Cause::KeyFromFuture => NativeRemedy::KeyFromFuture,
        Cause::CursorUnusable => NativeRemedy::CursorUnusable,
        Cause::RetentionTooLong => NativeRemedy::RetentionTooLong { greatest_seconds: wire.greatest_retain_seconds? },
        Cause::PredecessorMoved => NativeRemedy::PredecessorMoved,
        Cause::BoundLowered => NativeRemedy::BoundLowered,
    })
}

/// Canonical single encoder from Foundation `Anomaly` to `rtdb.error.v1.Error`.
pub fn encode_anomaly(native: &Anomaly) -> Error {
    let kind = &native.kind;
    let message = native.message.as_deref().unwrap_or_else(|| native.diagnostic_code());
    let root = native.rejected_grant_root();
    Error {
        kind: wire_kind(kind) as i32,
        message: message.to_owned(),
        diagnostics: Some(ErrorDiagnostics {
            retry_after: native.retry_after().map(proto_duration),
            effect: wire_effect(native.effect()) as i32,
            limit: native.limit().map(|limit| wire_limit(limit) as i32),
        }),
        route: wire_route(kind),
        feature: native
            .context
            .get("feature")
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned),
        overload: native.overload().map(|dimension| wire_overload(dimension) as i32),
        erased_unit: native.erased_unit().map(<[u8]>::to_vec),
        expected_calibration_bound: native.expected_calibration_bound(),
        root_id: root.map(|root| root.id.to_owned()),
        root_version: root.map(|root| root.version),
        current_root_version: root.and_then(|root| root.current_version),
        root_pool: root.and_then(|root| root.pool).map(str::to_owned),
        reservation_stock_exhausted: match kind {
            Kind::Conflict(ConflictKind::ReservationStockExhausted(exhaustion)) => Some(wire_reservation_stock(*exhaustion)),
            _ => None,
        },
        busy_code: native.busy_code().map(str::to_owned),
        receipt_position: match *kind {
            Kind::Conflict(ConflictKind::RetryUnverifiable { position }) => Some(position),
            _ => None,
        },
        staging_release: match *kind {
            Kind::Conflict(ConflictKind::PublicationAbandoned { position, released_bytes }) =>
                Some(StagingRelease { position, cap: None, released_bytes: Some(released_bytes) }),
            Kind::Conflict(ConflictKind::StagedErased { position, released_bytes }) =>
                Some(StagingRelease { position, cap: None, released_bytes }),
            Kind::Conflict(ConflictKind::StagedRestored { position, cap, released_bytes }) =>
                Some(StagingRelease { position, cap: Some(cap), released_bytes: Some(released_bytes) }),
            _ => None,
        },
        publication_moved_cause: match kind {
            Kind::Conflict(ConflictKind::PublicationMoved { cause }) => Some(match cause {
                PublicationMoveCause::Manifest => WirePublicationMoveCause::Manifest,
                PublicationMoveCause::Root => WirePublicationMoveCause::Root,
                PublicationMoveCause::Placement => WirePublicationMoveCause::Placement,
                PublicationMoveCause::Lease => WirePublicationMoveCause::Lease,
            }.into()),
            _ => None,
        },
        remedy: native.remedy().map(wire_remedy),
    }
}

fn decode_staging_release(wire: &Error) -> Kind {
    let Some(&StagingRelease { position, cap, released_bytes }) = wire.staging_release.as_ref() else {
        return Kind::Fault(FaultKind::Internal);
    };
    if position == 0 || released_bytes == Some(0) {
        return Kind::Fault(FaultKind::Internal);
    }
    let kind = match (ErrorKind::try_from(wire.kind), cap, released_bytes) {
        (Ok(ErrorKind::ConflictPublicationAbandoned), None, Some(released_bytes)) =>
            ConflictKind::PublicationAbandoned { position, released_bytes },
        (Ok(ErrorKind::ConflictStagedErased), None, released_bytes) =>
            ConflictKind::StagedErased { position, released_bytes },
        (Ok(ErrorKind::ConflictStagedRestored), Some(cap), Some(released_bytes)) if cap < position =>
            ConflictKind::StagedRestored { position, cap, released_bytes },
        _ => return Kind::Fault(FaultKind::Internal),
    };
    Kind::Conflict(kind)
}

/// Canonical single decoder from `rtdb.error.v1.Error` to Foundation `Anomaly`.
pub fn decode_anomaly(wire: &Error) -> Anomaly {
    let limit = wire
        .diagnostics
        .as_ref()
        .and_then(|d| d.limit)
        .and_then(|raw| WireLimit::try_from(raw).ok())
        .and_then(native_limit);
    let kind = match ErrorKind::try_from(wire.kind).unwrap_or(ErrorKind::Unspecified) {
        ErrorKind::Unspecified | ErrorKind::FaultInternal => Kind::Fault(FaultKind::Internal),
        ErrorKind::IncorrectInvalid => Kind::Incorrect(IncorrectKind::Invalid),
        ErrorKind::IncorrectProtocolViolation => Kind::Incorrect(IncorrectKind::ProtocolViolation),
        ErrorKind::IncorrectTransactionCharacteristicsFixed => {
            Kind::Incorrect(IncorrectKind::TransactionCharacteristicsFixed)
        }
        ErrorKind::IncorrectNumericValueOutOfRange => {
            Kind::Incorrect(IncorrectKind::NumericValueOutOfRange)
        }
        ErrorKind::IncorrectInputOutOfOrder => Kind::Incorrect(IncorrectKind::InputOutOfOrder),
        ErrorKind::IncorrectGrammarRejected => Kind::Incorrect(IncorrectKind::Invalid),
        ErrorKind::IncorrectInvalidEntityId => Kind::Incorrect(IncorrectKind::InvalidEntityId),
        ErrorKind::IncorrectUnindexedTx => Kind::Incorrect(IncorrectKind::UnindexedTx),
        ErrorKind::IncorrectInvalidArgText => Kind::Incorrect(IncorrectKind::InvalidArgText),
        ErrorKind::IncorrectInvalidArgBinary => Kind::Incorrect(IncorrectKind::InvalidArgBinary),
        ErrorKind::IncorrectUnknownBasis => Kind::Incorrect(IncorrectKind::UnknownBasis),
        ErrorKind::IncorrectLimitExceeded => match limit {
            Some(class) => Kind::Incorrect(IncorrectKind::LimitExceeded(class)),
            None => Kind::Fault(FaultKind::Internal),
        },
        ErrorKind::IncorrectUnitIdTooShort => Kind::Incorrect(IncorrectKind::UnitIdTooShort),
        ErrorKind::IncorrectInvalidPredicate => Kind::Incorrect(IncorrectKind::InvalidPredicate),
        ErrorKind::IncorrectInvalidReadWitness => Kind::Incorrect(IncorrectKind::InvalidReadWitness),
        ErrorKind::IncorrectErasedAggregateField => Kind::Incorrect(IncorrectKind::ErasedAggregateField),
        ErrorKind::IncorrectPinConflict => Kind::Incorrect(IncorrectKind::PinConflict),
        ErrorKind::IncorrectOutOfWindow => Kind::Incorrect(IncorrectKind::OutOfWindow),
        ErrorKind::IncorrectStaleWorkBoundLowered => Kind::Incorrect(IncorrectKind::StaleWorkBoundLowered),
        ErrorKind::IncorrectFounderAuthorityIntegrity => Kind::Incorrect(IncorrectKind::FounderAuthorityIntegrity),
        ErrorKind::IncorrectNotAFounder => Kind::Incorrect(IncorrectKind::NotAFounder),
        ErrorKind::NotFoundFounderUndeclared => Kind::NotFound(NotFoundKind::FounderUndeclared),
        ErrorKind::NotFoundFenceRebuildUnknown => Kind::NotFound(NotFoundKind::FenceRebuildUnknown),
        ErrorKind::Unsupported => Kind::Unsupported(UnsupportedKind::Unsupported),
        ErrorKind::UnsupportedReservationDisabled => Kind::Unsupported(UnsupportedKind::ReservationDisabled),
        ErrorKind::UnsupportedBehindSchema => Kind::Unsupported(UnsupportedKind::BehindSchema),
        ErrorKind::NotFound => Kind::NotFound(NotFoundKind::NotFound),
        ErrorKind::NotFoundDatabase => Kind::NotFound(NotFoundKind::Database),
        ErrorKind::NotFoundTable => Kind::NotFound(NotFoundKind::Table),
        ErrorKind::NotFoundMissingObject => Kind::NotFound(NotFoundKind::MissingObject),
        ErrorKind::NotFoundKeyExpired => Kind::NotFound(NotFoundKind::KeyExpired),
        ErrorKind::NotFoundCutRetired => Kind::NotFound(NotFoundKind::CutRetired),
        ErrorKind::NotFoundNotRetained => Kind::NotFound(NotFoundKind::NotRetained),
        ErrorKind::NotFoundCutUnsealable => Kind::NotFound(NotFoundKind::CutUnsealable),
        ErrorKind::NotFoundIncompleteHistory => Kind::NotFound(NotFoundKind::IncompleteHistory),
        ErrorKind::ForbiddenPermissionDenied => Kind::Forbidden(ForbiddenKind::PermissionDenied),
        ErrorKind::ForbiddenAuthenticationFailed => {
            Kind::Forbidden(ForbiddenKind::AuthenticationFailed)
        }
        ErrorKind::ForbiddenNoMatchingRule => Kind::Forbidden(ForbiddenKind::NoMatchingRule),
        ErrorKind::ForbiddenOutOfScope => Kind::Forbidden(ForbiddenKind::OutOfScope),
        ErrorKind::ForbiddenIdTaken => Kind::Forbidden(ForbiddenKind::IdTaken),
        ErrorKind::ForbiddenLedgerClass => Kind::Forbidden(ForbiddenKind::LedgerClass),
        ErrorKind::ForbiddenNotOwner => Kind::Forbidden(ForbiddenKind::NotOwner),
        ErrorKind::ForbiddenGrantRootRotationNotAuthorized => Kind::Forbidden(ForbiddenKind::GrantRootRotationNotAuthorized),
        ErrorKind::ForbiddenProtectedRowUnreadable => Kind::Forbidden(ForbiddenKind::ProtectedRowUnreadable),
        ErrorKind::ForbiddenConstraintAboveWriter => Kind::Forbidden(ForbiddenKind::ConstraintAboveWriter),
        ErrorKind::Conflict => Kind::Conflict(ConflictKind::Conflict),
        ErrorKind::ConflictOptimistic => Kind::Conflict(ConflictKind::OptimisticConflict),
        ErrorKind::ConflictSerializationFailure => {
            Kind::Conflict(ConflictKind::SerializationFailure)
        }
        ErrorKind::ConflictAssertFailed => Kind::Conflict(ConflictKind::AssertFailed),
        ErrorKind::ConflictPreparedQueryOutOfDate => {
            Kind::Conflict(ConflictKind::PreparedQueryOutOfDate)
        }
        ErrorKind::IncorrectKeyColumnChanged => Kind::Incorrect(IncorrectKind::KeyColumnChanged),
        ErrorKind::IncorrectReservedColumn => Kind::Incorrect(IncorrectKind::ReservedColumn),
        ErrorKind::IncorrectPublicationWrongDatabase => Kind::Incorrect(IncorrectKind::PublicationWrongDatabase),
        ErrorKind::IncorrectMemberIpv4 => Kind::Incorrect(IncorrectKind::MemberIpv4),
        ErrorKind::ConflictRankedContinuationStale => Kind::Conflict(ConflictKind::RankedContinuationStale),
        ErrorKind::ConflictFusionImage => Kind::Conflict(ConflictKind::FusionImageConflict),
        ErrorKind::ConflictReadExpired => Kind::Conflict(ConflictKind::ReadExpired),
        ErrorKind::ConflictKeyConflict => Kind::Conflict(ConflictKind::KeyConflict),
        ErrorKind::ConflictSuspended => Kind::Conflict(ConflictKind::Suspended),
        ErrorKind::ConflictHeadMoved => Kind::Conflict(ConflictKind::HeadMoved),
        ErrorKind::ConflictCutUndone => Kind::Conflict(ConflictKind::CutUndone),
        ErrorKind::ConflictFenced => Kind::Conflict(ConflictKind::Fenced),
        ErrorKind::ConflictWriterEpochStale => Kind::Conflict(ConflictKind::WriterEpochStale),
        ErrorKind::ConflictQuarantined => Kind::Conflict(ConflictKind::Quarantined),
        ErrorKind::ConflictNameTaken => Kind::Conflict(ConflictKind::NameTaken),
        ErrorKind::ConflictForkNeverAdmitted => Kind::Conflict(ConflictKind::ForkNeverAdmitted),
        ErrorKind::ConflictForkAttachSelected => Kind::Conflict(ConflictKind::ForkAttachSelected),
        ErrorKind::ConflictForkDiscardSelected => Kind::Conflict(ConflictKind::ForkDiscardSelected),
        ErrorKind::ConflictForkIdSpent => Kind::Conflict(ConflictKind::ForkIdSpent),
        ErrorKind::ConflictBirthEndedUnborn => Kind::Conflict(ConflictKind::BirthEndedUnborn),
        ErrorKind::ConflictBirthPoolUncovered => Kind::Conflict(ConflictKind::BirthPoolUncovered),
        ErrorKind::ConflictRestoreGivenUp => Kind::Conflict(ConflictKind::RestoreGivenUp),
        ErrorKind::Busy => Kind::Busy(BusyKind::Busy),
        // An overload names its dimension; one without a known dimension is a plain, later-retried Busy.
        ErrorKind::BusyOverloaded => wire
            .overload
            .and_then(|raw| WireOverload::try_from(raw).ok())
            .and_then(native_overload)
            .map_or(Kind::Busy(BusyKind::Busy), |dimension| Kind::Busy(BusyKind::Overloaded(dimension))),
        ErrorKind::BusyResourceExhausted => Kind::Busy(BusyKind::ResourceExhausted),
        ErrorKind::BusyBasisAhead => Kind::Busy(BusyKind::BasisAhead),
        ErrorKind::BusyErasurePending => Kind::Busy(BusyKind::ErasurePending),
        ErrorKind::Unavailable => Kind::Unavailable(UnavailableKind::Unavailable),
        ErrorKind::UnavailableVectorUncalibrated => Kind::Unavailable(UnavailableKind::VectorUncalibrated),
        ErrorKind::UnavailableStopping => Kind::Unavailable(UnavailableKind::Stopping),
        ErrorKind::UnavailablePeerIo => Kind::Unavailable(UnavailableKind::PeerIo),
        ErrorKind::UnavailableTerminalUnsealed => {
            Kind::Unavailable(UnavailableKind::TerminalUnsealed)
        }
        ErrorKind::UnavailableReadRestartsExhausted => {
            Kind::Unavailable(UnavailableKind::ReadRestartsExhausted)
        }
        ErrorKind::InterruptedCancelled => Kind::Interrupted(InterruptedKind::Cancelled),
        ErrorKind::InterruptedWithdrawn => Kind::Interrupted(InterruptedKind::Withdrawn),
        ErrorKind::InterruptedDeadlineExceeded => {
            Kind::Interrupted(InterruptedKind::DeadlineExceeded)
        }
        ErrorKind::InterruptedCompletionUnknown => {
            Kind::Interrupted(InterruptedKind::CompletionUnknown)
        }
        ErrorKind::FaultCorruptObject => Kind::Fault(FaultKind::CorruptObject),
        ErrorKind::FaultKeyLost => Kind::Fault(FaultKind::KeyLost),
        ErrorKind::FaultRegressed => Kind::Fault(FaultKind::Regressed),
        ErrorKind::InterruptedEquivocated => Kind::Interrupted(InterruptedKind::Equivocated),
        ErrorKind::UnavailableKeyMissing => Kind::Unavailable(UnavailableKind::KeyMissing),
        ErrorKind::UnavailableOutcomeUnknown => Kind::Unavailable(UnavailableKind::OutcomeUnknown),
        ErrorKind::IncorrectNotDisposed => Kind::Incorrect(IncorrectKind::NotDisposed),
        ErrorKind::IncorrectNotEnded => Kind::Incorrect(IncorrectKind::NotEnded),
        ErrorKind::NotFoundNoHead => Kind::NotFound(NotFoundKind::NoHead),
        ErrorKind::ConflictReadFenceAdvanced => Kind::Conflict(ConflictKind::ReadFenceAdvanced),
        ErrorKind::ConflictLedgerOvertaken => Kind::Conflict(ConflictKind::LedgerOvertaken),
        ErrorKind::ConflictClockRefused => Kind::Conflict(ConflictKind::ClockRefused),
        ErrorKind::ConflictSuccessorMoved => Kind::Conflict(ConflictKind::SuccessorMoved),
        ErrorKind::ConflictLossRefuted => Kind::Conflict(ConflictKind::LossRefuted),
        ErrorKind::ConflictStandingState => Kind::Conflict(ConflictKind::StandingState),
        // An Erased kind without its unit is malformed, read like an unknown kind.
        ErrorKind::ConflictErased => match &wire.erased_unit {
            Some(unit) => Kind::Conflict(ConflictKind::Erased { unit: unit.clone() }),
            None => Kind::Fault(FaultKind::Internal),
        },
        ErrorKind::ConflictExpired => Kind::Conflict(ConflictKind::Expired),
        ErrorKind::ConflictUnitErasedSinceDecision => Kind::Conflict(ConflictKind::UnitErasedSinceDecision),
        ErrorKind::ConflictEraseRetired => Kind::Conflict(ConflictKind::EraseRetired),
        ErrorKind::ConflictRowAbsent => Kind::Conflict(ConflictKind::RowAbsent),
        ErrorKind::ConflictGenerationEnded => Kind::Conflict(ConflictKind::GenerationEnded),
        ErrorKind::ConflictGenerationBelowFloor => Kind::Conflict(ConflictKind::GenerationBelowFloor),
        ErrorKind::ConflictFenceValueChanged => Kind::Conflict(ConflictKind::FenceValueChanged),
        ErrorKind::ConflictFencesUnconfirmed => Kind::Conflict(ConflictKind::FencesUnconfirmed),
        ErrorKind::BusyFencesUnenrolled => Kind::Busy(BusyKind::FencesUnenrolled),
        ErrorKind::ConflictIncarnationChanged => Kind::Conflict(ConflictKind::IncarnationChanged),
        ErrorKind::ConflictFenceLineageSuperseded => Kind::Conflict(ConflictKind::FenceLineageSuperseded),
        ErrorKind::BusyFenceRegistersUnavailable => Kind::Busy(BusyKind::FenceRegistersUnavailable),
        ErrorKind::BusyFenceRegisterBehind => Kind::Busy(BusyKind::FenceRegisterBehind),
        ErrorKind::BusyFenceRegisterRebuilt => Kind::Busy(BusyKind::FenceRegisterRebuilt),
        ErrorKind::BusySpan => Kind::Busy(BusyKind::SpanBusy),
        ErrorKind::BusyNoBirthPool => Kind::Busy(BusyKind::NoBirthPool),
        ErrorKind::BusyFenceCensusUnsettled => Kind::Busy(BusyKind::FenceCensusUnsettled),
        ErrorKind::ForbiddenFenceEnrolledCellMove => Kind::Forbidden(ForbiddenKind::FenceEnrolledCellMove),
        ErrorKind::ConflictDuplicate => Kind::Conflict(ConflictKind::Duplicate),
        ErrorKind::ConflictCapacityExceeded => Kind::Conflict(ConflictKind::CapacityExceeded),
        ErrorKind::ConflictReservationStockExhausted => wire.reservation_stock_exhausted.as_ref()
            .and_then(native_reservation_stock)
            .map_or(Kind::Fault(FaultKind::Internal), |exhaustion| Kind::Conflict(ConflictKind::ReservationStockExhausted(exhaustion))),
        ErrorKind::ConflictPublicationMoved => match wire.publication_moved_cause.and_then(|cause| WirePublicationMoveCause::try_from(cause).ok()) {
            Some(WirePublicationMoveCause::Manifest) => Kind::Conflict(ConflictKind::PublicationMoved { cause: PublicationMoveCause::Manifest }),
            Some(WirePublicationMoveCause::Root) => Kind::Conflict(ConflictKind::PublicationMoved { cause: PublicationMoveCause::Root }),
            Some(WirePublicationMoveCause::Placement) => Kind::Conflict(ConflictKind::PublicationMoved { cause: PublicationMoveCause::Placement }),
            Some(WirePublicationMoveCause::Lease) => Kind::Conflict(ConflictKind::PublicationMoved { cause: PublicationMoveCause::Lease }),
            Some(WirePublicationMoveCause::Unspecified) | None => Kind::Fault(FaultKind::Internal),
        },
        ErrorKind::ConflictPublicationAbandoned | ErrorKind::ConflictStagedErased | ErrorKind::ConflictStagedRestored =>
            decode_staging_release(wire),
        ErrorKind::IncorrectClientAdmissionTagInvalid => Kind::Incorrect(IncorrectKind::ClientAdmissionTagInvalid),
        ErrorKind::IncorrectClientAdmissionTagTooLarge => Kind::Incorrect(IncorrectKind::ClientAdmissionTagTooLarge),
        ErrorKind::ConflictRetryBirthRebound => Kind::Conflict(ConflictKind::RetryBirthRebound),
        ErrorKind::ConflictRetryHistoryLost => Kind::Conflict(ConflictKind::RetryHistoryLost),
        ErrorKind::ConflictRetryAnotherPlace => Kind::Conflict(ConflictKind::RetryAnotherPlace),
        ErrorKind::ForbiddenReactionAuthorityRevoked => Kind::Forbidden(ForbiddenKind::ReactionAuthorityRevoked),
        ErrorKind::ForbiddenNoStableActor => Kind::Forbidden(ForbiddenKind::NoStableActor),
        ErrorKind::ForbiddenConfigurationDrift => Kind::Forbidden(ForbiddenKind::ConfigurationDrift),
        ErrorKind::ConflictRetryUnverifiable => match wire.receipt_position {
            Some(position) if position > 0 => Kind::Conflict(ConflictKind::RetryUnverifiable { position }),
            _ => Kind::Fault(FaultKind::Internal),
        },
        ErrorKind::BusyStagingExhausted => Kind::Busy(BusyKind::StagingExhausted),
        ErrorKind::BusyErasureBehind => Kind::Busy(BusyKind::ErasureBehind),
        ErrorKind::BusyEraseStagingHeld => Kind::Busy(BusyKind::EraseStagingHeld),
        ErrorKind::BusyErasureFenced => Kind::Busy(BusyKind::ErasureFenced),
        ErrorKind::ConflictPoolNotEmpty => Kind::Conflict(ConflictKind::PoolNotEmpty),
        ErrorKind::ConflictPoolClosed => Kind::Conflict(ConflictKind::PoolClosed),
        ErrorKind::ConflictGrantRootRotationStale => Kind::Conflict(ConflictKind::GrantRootRotationStale),
        ErrorKind::BusyFlushPressure => Kind::Busy(BusyKind::FlushPressure),
        ErrorKind::BusyLogFull => Kind::Busy(BusyKind::LogFull),
        ErrorKind::BusyNeedReads => Kind::Busy(BusyKind::NeedReads),
        ErrorKind::BusyUncertifiedCoverage => Kind::Busy(BusyKind::UncertifiedCoverage),
        ErrorKind::BusyParkUnsettled => Kind::Busy(BusyKind::ParkUnsettled),
        ErrorKind::UnavailableLogUnavailable => Kind::Unavailable(UnavailableKind::LogUnavailable),
        ErrorKind::UnavailableSegmentExpired => Kind::Unavailable(UnavailableKind::SegmentExpired),
        ErrorKind::FaultPlainCommitment => Kind::Fault(FaultKind::PlainCommitment),
        ErrorKind::FaultNonEraseRecord => Kind::Fault(FaultKind::NonEraseRecord),
        ErrorKind::FaultDisposedMarkLost => Kind::Fault(FaultKind::DisposedMarkLost),
        ErrorKind::FaultErasureIncident => Kind::Fault(FaultKind::ErasureIncident),
        ErrorKind::FaultUnrecordableDecision => Kind::Fault(FaultKind::UnrecordableDecision),
        ErrorKind::ConflictShardLate => Kind::Conflict(ConflictKind::ShardLate),
        ErrorKind::ConflictHoldGated => Kind::Conflict(ConflictKind::HoldGated),
        ErrorKind::ConflictFenceRebuildConflict => Kind::Conflict(ConflictKind::FenceRebuildConflict),
        ErrorKind::ConflictLayoutGenerationStale => Kind::Conflict(ConflictKind::LayoutGenerationStale),
        ErrorKind::ConflictReactionFiringNotPending => Kind::Conflict(ConflictKind::ReactionFiringNotPending),
        ErrorKind::ConflictReactionSourcesRetired => Kind::Conflict(ConflictKind::ReactionSourcesRetired),
        ErrorKind::ConflictGlobalChanged => Kind::Conflict(ConflictKind::GlobalChanged),
        ErrorKind::RouteGone => Kind::Route(NativeRoute::Gone),
        // A Moved kind without its pool is malformed, read like an unknown kind.
        ErrorKind::RouteMoved => match wire.route.as_ref().and_then(|r| r.refusal.as_ref()) {
            Some(WireRouteOneof::Moved(moved)) => Kind::Route(NativeRoute::Moved {
                pool: moved.pool.clone(),
                generation: moved.route_generation,
            }),
            _ => Kind::Fault(FaultKind::Internal),
        },
        ErrorKind::RouteNotHere => {
            let redirect = wire
                .route
                .as_ref()
                .and_then(|r| match &r.refusal {
                    Some(WireRouteOneof::NotHereRedirect(s)) if !s.is_empty() => Some(s.clone()),
                    _ => None,
                });
            Kind::Route(NativeRoute::NotHere { redirect })
        }
        ErrorKind::RouteWriterClosing => Kind::Route(NativeRoute::WriterClosing),
        ErrorKind::RouteNotSeat => Kind::Route(NativeRoute::NotSeat),
        ErrorKind::RouteNoWriter => Kind::Route(NativeRoute::NoWriter),
    };
    // A definite kind can carry indeterminate prior use for a keyed refusal.
    let mut anomaly = Anomaly::from_code(kind.code(), wire.message.clone());
    if anomaly.effect() == NativeEffect::NotApplied
        && wire.diagnostics.as_ref().is_some_and(|diagnostics| diagnostics.effect == WireEffect::MayHaveApplied as i32)
    {
        anomaly = anomaly.with_prior_use_unknown();
    }
    if let Some(code) = &wire.busy_code {
        anomaly = anomaly.with_busy_code(code.clone());
    }
    if let Some(delay) = wire
        .diagnostics
        .as_ref()
        .and_then(|diag| diag.retry_after.as_ref())
        .and_then(native_duration)
    {
        anomaly = anomaly.with_retry_after(delay);
    }
    if let Some(bound) = wire.expected_calibration_bound
        && anomaly.admits_calibration_bound()
    {
        anomaly = anomaly.with_expected_calibration_bound(bound);
    }
    if matches!(kind, Kind::Forbidden(ForbiddenKind::PermissionDenied | ForbiddenKind::AuthenticationFailed))
        && let (Some(id), Some(version)) = (wire.root_id.as_deref(), wire.root_version)
    {
        anomaly = anomaly.with_rejected_grant_root(rtdb_value::error::RejectedGrantRoot {
            id, version, current_version: wire.current_root_version, pool: wire.root_pool.as_deref(),
        });
    }
    if let Some(feature) = &wire.feature {
        anomaly = anomaly.with_context("feature", serde_json::Value::String(feature.clone()));
    }
    if let Some(remedy) = wire.remedy.as_ref().and_then(native_remedy) {
        anomaly = anomaly.with_remedy(remedy);
    }
    anomaly
}

pub fn encode_error_bytes(native: &Anomaly) -> Vec<u8> {
    encode_anomaly(native).encode_to_vec()
}

pub fn decode_error_bytes(bytes: &[u8]) -> Result<Anomaly, prost::DecodeError> {
    if rtdb_effects::buggify!("wire::fragment_error_detail") {
        let (first, rest) = bytes.split_at(bytes.len() / 2);
        return Error::decode(bytes::Buf::chain(first, rest)).map(|wire| decode_anomaly(&wire));
    }
    Error::decode(bytes).map(|wire| decode_anomaly(&wire))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::error::Code;

    #[test]
    fn fragmented_detail_preserves_uncertain_outcomes_and_rejects_truncation() {
        use rtdb_effects::buggify::{BUGGIFY_PPM_SCALE, BuggifyConfig, BuggifyGuard};

        let kind = Kind::Conflict(ConflictKind::RetryUnverifiable { position: 300 });
        let bytes = encode_error_bytes(&Anomaly::from_code(kind.code(), "receipt history expired"));
        let _guard = BuggifyGuard::enter(33, BuggifyConfig::always_active(BUGGIFY_PPM_SCALE));
        let decoded = decode_error_bytes(&bytes).unwrap();
        assert_eq!(decoded.kind, kind);
        assert_eq!(decoded.effect(), NativeEffect::MayHaveApplied);
        assert!(decode_error_bytes(&[0x0a, 0x02, 0x01]).is_err());
    }

    #[test]
    fn a_remedy_crosses_with_its_values_and_one_that_is_unknown_is_left_out() {
        use rtdb_value::timestamp::Timestamp;

        let refusal = Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "refused");
        assert_eq!(encode_anomaly(&refusal).remedy, None);
        for remedy in [
            NativeRemedy::PinEndTooEarly { earliest: Timestamp(51) }, NativeRemedy::PinSettled, NativeRemedy::PageTokenExpired,
            NativeRemedy::CutPastHead { greatest: None }, NativeRemedy::CutPastHead { greatest: Some(8) },
            NativeRemedy::RestorePastHead { greatest: 8 }, NativeRemedy::CutBeforeFloor { floor: 9 }, NativeRemedy::HoldDecisionOutdated,
            NativeRemedy::KeyFromFuture, NativeRemedy::CursorUnusable, NativeRemedy::RetentionTooLong { greatest_seconds: 60 },
            NativeRemedy::PredecessorMoved, NativeRemedy::BoundLowered,
        ] {
            let wire = encode_anomaly(&refusal.clone().with_remedy(remedy));
            assert_eq!(decode_anomaly(&wire).remedy(), Some(remedy));
            let newer = Error { remedy: wire.remedy.map(|remedy| WireRemedy { cause: 99, ..remedy }), ..wire };
            assert_eq!(decode_anomaly(&newer).remedy(), None);
        }
    }

    #[test]
    fn a_retired_shard_movement_kind_decodes_as_unknown() {
        let wire = Error { kind: 101, ..Default::default() };
        assert_eq!(decode_anomaly(&wire).kind, Kind::Fault(FaultKind::Internal));
    }

    #[test]
    fn retained_release_unverifiable_round_trips_its_position() {
        let kind = Kind::Conflict(ConflictKind::RetryUnverifiable { position: 11 });
        let error = Anomaly::from_code(kind.code(), "The recorded body cannot be compared");
        let wire = encode_anomaly(&error);
        let decoded = decode_anomaly(&wire);
        assert_eq!(decoded.kind, kind);
        assert_eq!(decoded.effect(), NativeEffect::MayHaveApplied);
    }

    #[test]
    fn staging_release_round_trips_position_cap_and_bytes() {
        for kind in [
            ConflictKind::PublicationAbandoned { position: 11, released_bytes: 300 },
            ConflictKind::StagedErased { position: 12, released_bytes: Some(200) },
            ConflictKind::StagedErased { position: 13, released_bytes: None },
            ConflictKind::StagedRestored { position: 14, cap: 11, released_bytes: 100 },
        ] {
            let error = Anomaly::from_code(Kind::Conflict(kind).code(), "Staging settled");
            let wire = encode_anomaly(&error);
            assert_eq!(decode_anomaly(&wire).kind, error.kind);
            let malformed = Error { staging_release: None, ..wire };
            assert_eq!(decode_anomaly(&malformed).kind, Kind::Fault(FaultKind::Internal));
        }
    }

    #[test]
    fn publication_movement_round_trips_one_code_and_each_cause() {
        for cause in [PublicationMoveCause::Manifest, PublicationMoveCause::Root,
            PublicationMoveCause::Placement, PublicationMoveCause::Lease] {
            let error = Anomaly::publication_moved(cause, "Staging premise changed");
            let wire = encode_anomaly(&error);
            assert_eq!(wire.kind, ErrorKind::ConflictPublicationMoved as i32);
            assert_eq!(decode_anomaly(&wire).kind, error.kind);
            assert_eq!(decode_anomaly(&wire).code.name, "rtdb.error/conflict-publication-moved");
            let malformed = Error { publication_moved_cause: None, ..wire };
            assert_eq!(decode_anomaly(&malformed).kind, Kind::Fault(FaultKind::Internal));
        }
    }

    #[test]
    fn rejected_grant_root_round_trips_public_versions() {
        let root = rtdb_value::error::RejectedGrantRoot {
            id: "pool-signer", version: 3, current_version: Some(5), pool: Some("example"),
        };
        let kind = Kind::Forbidden(ForbiddenKind::PermissionDenied);
        let rejection = Anomaly::from_code(kind.code(), "refused").with_rejected_grant_root(root);
        let wire = encode_anomaly(&rejection);
        assert_eq!(wire.root_id.as_deref(), Some("pool-signer"));
        assert_eq!(wire.root_version, Some(3));
        assert_eq!(wire.current_root_version, Some(5));
        assert_eq!(wire.root_pool.as_deref(), Some("example"));
        assert_eq!(decode_anomaly(&wire).rejected_grant_root(), Some(root));
        let unrelated = Error { kind: ErrorKind::Unavailable as i32, ..wire };
        assert_eq!(decode_anomaly(&unrelated).rejected_grant_root(), None);
    }

    #[test]
    fn vector_calibration_refusal_preserves_the_kind_and_optional_bound() {
        let kind = Kind::Unavailable(UnavailableKind::VectorUncalibrated);
        let error = Anomaly::from_code(kind.code(), "calibration required");
        let wire = encode_anomaly(&error);
        assert_eq!(wire.kind, ErrorKind::UnavailableVectorUncalibrated as i32);
        assert_eq!(wire.expected_calibration_bound, None);
        let wire = encode_anomaly(&error.with_expected_calibration_bound(0.25));
        assert_eq!(wire.expected_calibration_bound, Some(0.25));
        let decoded = decode_anomaly(&wire);
        assert!(decoded.is(&kind));
        assert_eq!(decoded.expected_calibration_bound(), Some(0.25));
        let unrelated = Error { kind: ErrorKind::Unavailable as i32, ..wire };
        assert_eq!(decode_anomaly(&unrelated).expected_calibration_bound(), None);
    }

    #[test]
    fn missing_limit_evidence_never_names_a_program_budget() {
        let kind = Kind::Incorrect(IncorrectKind::LimitExceeded(NativeLimit::Program));
        let mut wire = encode_anomaly(&Anomaly::from_code(kind.code(), "limit"));
        assert_eq!(decode_anomaly(&wire).kind, kind);
        for class in [None, Some(0), Some(i32::MAX)] {
            wire.diagnostics.as_mut().unwrap().limit = class;
            assert_eq!(decode_anomaly(&wire).kind, Kind::Fault(FaultKind::Internal));
        }
    }

    #[test]
    fn vector_work_diagnostics_survive_the_existing_row_count_wire_kind() {
        let kind = Kind::Incorrect(IncorrectKind::LimitExceeded(NativeLimit::RowCount));
        let error = Anomaly::from_code(kind.code(), "vector continuation").with_expected_calibration_bound(0.25);
        let wire = encode_anomaly(&error);
        assert_eq!(wire.kind, ErrorKind::IncorrectLimitExceeded as i32);
        let decoded = decode_anomaly(&wire);
        assert!(decoded.is(&kind));
        assert_eq!(decoded.expected_calibration_bound(), Some(0.25));
    }

    #[test]
    fn anomaly_error_wire_roundtrip_preserves_kind_effect_limit_route_and_retry_after() {
        let cases = [
            Anomaly::from_code(
                Code::new(
                    "rtdb.session/interrupted",
                    Kind::Interrupted(InterruptedKind::CompletionUnknown),
                ),
                "send fate unknown",
            ),
            Anomaly::from_code(
                Code::new(
                    "rtdb.session/deadline",
                    Kind::Interrupted(InterruptedKind::DeadlineExceeded),
                ),
                "budget lapsed",
            )
            .with_retry_after(Duration::from_millis(75)),
            Anomaly::from_code(
                Code::new(
                    "rtdb.columnar/limit",
                    Kind::Incorrect(IncorrectKind::LimitExceeded(NativeLimit::RowCount)),
                ),
                "too many rows",
            ),
            Anomaly::route(
                NativeRoute::NotHere {
                    redirect: Some("node-2:5432".into()),
                },
                "database resides elsewhere",
            ),
            Anomaly::route(NativeRoute::Gone, "name rebound"),
            Anomaly::moved("pool-b", 4),
            Anomaly::route(NativeRoute::WriterClosing, "writer closing"),
            Anomaly::overloaded(Overload::Pins, "the database's holds are full"),
        ];

        for expected in cases {
            let bytes = encode_error_bytes(&expected);
            let actual = decode_error_bytes(&bytes).unwrap();
            assert_eq!(actual.kind, expected.kind);
            assert_eq!(actual.code, expected.kind.code(), "a decoded anomaly holds its kind's own code");
            assert_eq!(actual.effect(), expected.effect());
            assert_eq!(actual.retry_after(), expected.retry_after());
            assert_eq!(actual.limit(), expected.limit());
        }
    }

    #[test]
    fn a_moved_refusal_carries_its_pool_and_route_generation_and_is_malformed_without_them() {
        let wire = encode_anomaly(&Anomaly::moved("pool-b", 7));
        assert_eq!(wire.kind, ErrorKind::RouteMoved as i32);
        assert_eq!(
            wire.route.as_ref().and_then(|route| route.refusal.clone()),
            Some(WireRouteOneof::Moved(WireMoved { pool: "pool-b".into(), route_generation: 7 })),
        );
        assert_eq!(decode_anomaly(&wire).moved_to(), Some(("pool-b", 7)));
        let bare = Error { route: None, ..wire };
        assert_eq!(decode_anomaly(&bare).kind, Kind::Fault(FaultKind::Internal));
    }

    #[test]
    fn stable_actor_and_configuration_drift_refusals_carry_their_native_codes() {
        for (code, wire_kind) in [
            (Code::new("rtdb.auth/no-stable-actor", Kind::Forbidden(ForbiddenKind::NoStableActor)), ErrorKind::ForbiddenNoStableActor),
            (Code::new("rtdb.authz/configuration-drift", Kind::Forbidden(ForbiddenKind::ConfigurationDrift)),
                ErrorKind::ForbiddenConfigurationDrift),
        ] {
            let wire = encode_anomaly(&Anomaly::from_code(code.clone(), "refused"));
            assert_eq!(wire.kind, wire_kind as i32, "{code}");
            assert_eq!(wire.feature, None, "{code} is carried by its kind, not by a feature tag");
            assert_eq!(wire.diagnostics.as_ref().unwrap().effect, WireEffect::NotApplied as i32, "{code}");
            let decoded = decode_anomaly(&wire);
            assert_eq!(decoded.code, code, "the decoded anomaly holds the native code");
            assert_eq!(decoded.retry(), rtdb_value::error::Retry::Never, "{code}");
            assert_ne!(decoded.kind, Kind::Unavailable(UnavailableKind::Unavailable), "{code} is not an unavailable grant root");
        }
    }

    #[test]
    fn a_generation_floor_conflict_keeps_its_error_kind() {
        let kind = Kind::Conflict(ConflictKind::GenerationBelowFloor);
        let wire = encode_anomaly(&Anomaly::from_code(kind.code(), "The wrapping generation is below its floor"));
        assert_eq!(wire.kind, ErrorKind::ConflictGenerationBelowFloor as i32);
        assert_eq!(decode_anomaly(&wire).kind, kind);
    }

    #[test]
    fn an_erased_refusal_carries_its_unit_and_is_malformed_without_it() {
        let wire = encode_anomaly(&Anomaly::erased(b"subject".to_vec()));
        assert_eq!(wire.kind, ErrorKind::ConflictErased as i32);
        assert_eq!(wire.erased_unit.as_deref(), Some(&b"subject"[..]));
        assert_eq!(encode_anomaly(&Anomaly::moved("pool-b", 7)).erased_unit, None, "only an Erased kind names a unit");
        let decoded = decode_anomaly(&wire);
        assert_eq!(decoded.erased_unit(), Some(&b"subject"[..]));
        assert_eq!(decoded.retry(), rtdb_value::error::Retry::Never);
        let bare = Error { erased_unit: None, ..wire };
        assert_eq!(decode_anomaly(&bare).kind, Kind::Fault(FaultKind::Internal));
    }

    #[test]
    fn every_decision_leaf_round_trips_on_its_own_error_kind() {
        let leaves = [
            (Kind::Incorrect(IncorrectKind::UnitIdTooShort), ErrorKind::IncorrectUnitIdTooShort),
            (Kind::Incorrect(IncorrectKind::InvalidPredicate), ErrorKind::IncorrectInvalidPredicate),
            (Kind::Incorrect(IncorrectKind::InvalidReadWitness), ErrorKind::IncorrectInvalidReadWitness),
            (Kind::Incorrect(IncorrectKind::ErasedAggregateField), ErrorKind::IncorrectErasedAggregateField),
            (Kind::Incorrect(IncorrectKind::PinConflict), ErrorKind::IncorrectPinConflict),
            (Kind::Incorrect(IncorrectKind::OutOfWindow), ErrorKind::IncorrectOutOfWindow),
            (Kind::Incorrect(IncorrectKind::StaleWorkBoundLowered), ErrorKind::IncorrectStaleWorkBoundLowered),
            (Kind::Incorrect(IncorrectKind::FounderAuthorityIntegrity), ErrorKind::IncorrectFounderAuthorityIntegrity),
            (Kind::Incorrect(IncorrectKind::NotAFounder), ErrorKind::IncorrectNotAFounder),
            (Kind::NotFound(NotFoundKind::FounderUndeclared), ErrorKind::NotFoundFounderUndeclared),
            (Kind::NotFound(NotFoundKind::FenceRebuildUnknown), ErrorKind::NotFoundFenceRebuildUnknown),
            (Kind::NotFound(NotFoundKind::KeyExpired), ErrorKind::NotFoundKeyExpired),
            (Kind::NotFound(NotFoundKind::CutRetired), ErrorKind::NotFoundCutRetired),
            (Kind::NotFound(NotFoundKind::NotRetained), ErrorKind::NotFoundNotRetained),
            (Kind::NotFound(NotFoundKind::CutUnsealable), ErrorKind::NotFoundCutUnsealable),
            (Kind::NotFound(NotFoundKind::IncompleteHistory), ErrorKind::NotFoundIncompleteHistory),
            (Kind::Forbidden(ForbiddenKind::OutOfScope), ErrorKind::ForbiddenOutOfScope),
            (Kind::Conflict(ConflictKind::FenceValueChanged), ErrorKind::ConflictFenceValueChanged),
            (Kind::Conflict(ConflictKind::FencesUnconfirmed), ErrorKind::ConflictFencesUnconfirmed),
            (Kind::Busy(BusyKind::FencesUnenrolled), ErrorKind::BusyFencesUnenrolled),
            (Kind::Conflict(ConflictKind::IncarnationChanged), ErrorKind::ConflictIncarnationChanged),
            (Kind::Conflict(ConflictKind::FenceLineageSuperseded), ErrorKind::ConflictFenceLineageSuperseded),
            (Kind::Busy(BusyKind::FenceRegistersUnavailable), ErrorKind::BusyFenceRegistersUnavailable),
            (Kind::Busy(BusyKind::FenceRegisterBehind), ErrorKind::BusyFenceRegisterBehind),
            (Kind::Busy(BusyKind::FenceRegisterRebuilt), ErrorKind::BusyFenceRegisterRebuilt),
            (Kind::Busy(BusyKind::SpanBusy), ErrorKind::BusySpan),
            (Kind::Busy(BusyKind::NoBirthPool), ErrorKind::BusyNoBirthPool),
            (Kind::Busy(BusyKind::FenceCensusUnsettled), ErrorKind::BusyFenceCensusUnsettled),
            (Kind::Forbidden(ForbiddenKind::FenceEnrolledCellMove), ErrorKind::ForbiddenFenceEnrolledCellMove),
            (Kind::Forbidden(ForbiddenKind::LedgerClass), ErrorKind::ForbiddenLedgerClass),
            (Kind::Conflict(ConflictKind::Fenced), ErrorKind::ConflictFenced),
            (Kind::Conflict(ConflictKind::WriterEpochStale), ErrorKind::ConflictWriterEpochStale),
            (Kind::Conflict(ConflictKind::Quarantined), ErrorKind::ConflictQuarantined),
            (Kind::Conflict(ConflictKind::NameTaken), ErrorKind::ConflictNameTaken),
            (Kind::Conflict(ConflictKind::ForkNeverAdmitted), ErrorKind::ConflictForkNeverAdmitted),
            (Kind::Conflict(ConflictKind::ForkAttachSelected), ErrorKind::ConflictForkAttachSelected),
            (Kind::Conflict(ConflictKind::ForkDiscardSelected), ErrorKind::ConflictForkDiscardSelected),
            (Kind::Conflict(ConflictKind::ForkIdSpent), ErrorKind::ConflictForkIdSpent),
            (Kind::Conflict(ConflictKind::BirthEndedUnborn), ErrorKind::ConflictBirthEndedUnborn),
            (Kind::Conflict(ConflictKind::BirthPoolUncovered), ErrorKind::ConflictBirthPoolUncovered),
            (Kind::Conflict(ConflictKind::RestoreGivenUp), ErrorKind::ConflictRestoreGivenUp),
            (Kind::Fault(FaultKind::KeyLost), ErrorKind::FaultKeyLost),
            (Kind::Fault(FaultKind::Regressed), ErrorKind::FaultRegressed),
            (Kind::Interrupted(InterruptedKind::Equivocated), ErrorKind::InterruptedEquivocated),
            (Kind::Interrupted(InterruptedKind::Withdrawn), ErrorKind::InterruptedWithdrawn),
            (Kind::Unavailable(UnavailableKind::KeyMissing), ErrorKind::UnavailableKeyMissing),
            (Kind::Unavailable(UnavailableKind::OutcomeUnknown), ErrorKind::UnavailableOutcomeUnknown),
            (Kind::Incorrect(IncorrectKind::NotDisposed), ErrorKind::IncorrectNotDisposed),
            (Kind::Incorrect(IncorrectKind::NotEnded), ErrorKind::IncorrectNotEnded),
            (Kind::NotFound(NotFoundKind::NoHead), ErrorKind::NotFoundNoHead),
            (Kind::Conflict(ConflictKind::ReadFenceAdvanced), ErrorKind::ConflictReadFenceAdvanced),
            (Kind::Conflict(ConflictKind::LedgerOvertaken), ErrorKind::ConflictLedgerOvertaken),
            (Kind::Conflict(ConflictKind::ClockRefused), ErrorKind::ConflictClockRefused),
            (Kind::Conflict(ConflictKind::SuccessorMoved), ErrorKind::ConflictSuccessorMoved),
            (Kind::Conflict(ConflictKind::LossRefuted), ErrorKind::ConflictLossRefuted),
            (Kind::Conflict(ConflictKind::StandingState), ErrorKind::ConflictStandingState),
            (Kind::Conflict(ConflictKind::Expired), ErrorKind::ConflictExpired),
            (Kind::Conflict(ConflictKind::RowAbsent), ErrorKind::ConflictRowAbsent),
            (Kind::Incorrect(IncorrectKind::KeyColumnChanged), ErrorKind::IncorrectKeyColumnChanged),
            (Kind::Incorrect(IncorrectKind::ReservedColumn), ErrorKind::IncorrectReservedColumn),
            (Kind::Conflict(ConflictKind::LayoutGenerationStale), ErrorKind::ConflictLayoutGenerationStale),
            (Kind::Incorrect(IncorrectKind::MemberIpv4), ErrorKind::IncorrectMemberIpv4),
            (Kind::Conflict(ConflictKind::RankedContinuationStale), ErrorKind::ConflictRankedContinuationStale),
            (Kind::Conflict(ConflictKind::FusionImageConflict), ErrorKind::ConflictFusionImage),
            (Kind::Conflict(ConflictKind::Duplicate), ErrorKind::ConflictDuplicate),
            (Kind::Conflict(ConflictKind::CapacityExceeded), ErrorKind::ConflictCapacityExceeded),
            (Kind::Incorrect(IncorrectKind::PublicationWrongDatabase), ErrorKind::IncorrectPublicationWrongDatabase),
            (Kind::Incorrect(IncorrectKind::ClientAdmissionTagInvalid), ErrorKind::IncorrectClientAdmissionTagInvalid),
            (Kind::Incorrect(IncorrectKind::ClientAdmissionTagTooLarge), ErrorKind::IncorrectClientAdmissionTagTooLarge),
            (Kind::Conflict(ConflictKind::RetryBirthRebound), ErrorKind::ConflictRetryBirthRebound),
            (Kind::Conflict(ConflictKind::RetryHistoryLost), ErrorKind::ConflictRetryHistoryLost),
            (Kind::Conflict(ConflictKind::RetryAnotherPlace), ErrorKind::ConflictRetryAnotherPlace),
            (Kind::Forbidden(ForbiddenKind::ReactionAuthorityRevoked), ErrorKind::ForbiddenReactionAuthorityRevoked),
            (Kind::Forbidden(ForbiddenKind::NoStableActor), ErrorKind::ForbiddenNoStableActor),
            (Kind::Forbidden(ForbiddenKind::ConfigurationDrift), ErrorKind::ForbiddenConfigurationDrift),
            (Kind::Busy(BusyKind::StagingExhausted), ErrorKind::BusyStagingExhausted),
            (Kind::Conflict(ConflictKind::UnitErasedSinceDecision), ErrorKind::ConflictUnitErasedSinceDecision),
            (Kind::Conflict(ConflictKind::EraseRetired), ErrorKind::ConflictEraseRetired),
            (Kind::Busy(BusyKind::ErasureBehind), ErrorKind::BusyErasureBehind),
            (Kind::Busy(BusyKind::EraseStagingHeld), ErrorKind::BusyEraseStagingHeld),
            (Kind::Conflict(ConflictKind::PoolNotEmpty), ErrorKind::ConflictPoolNotEmpty),
            (Kind::Conflict(ConflictKind::PoolClosed), ErrorKind::ConflictPoolClosed),
            (Kind::Conflict(ConflictKind::GrantRootRotationStale), ErrorKind::ConflictGrantRootRotationStale),
            (Kind::Busy(BusyKind::FlushPressure), ErrorKind::BusyFlushPressure),
            (Kind::Busy(BusyKind::LogFull), ErrorKind::BusyLogFull),
            (Kind::Busy(BusyKind::NeedReads), ErrorKind::BusyNeedReads),
            (Kind::Busy(BusyKind::UncertifiedCoverage), ErrorKind::BusyUncertifiedCoverage),
            (Kind::Busy(BusyKind::ParkUnsettled), ErrorKind::BusyParkUnsettled),
            (Kind::Unavailable(UnavailableKind::LogUnavailable), ErrorKind::UnavailableLogUnavailable),
            (Kind::Unavailable(UnavailableKind::SegmentExpired), ErrorKind::UnavailableSegmentExpired),
            (Kind::Fault(FaultKind::PlainCommitment), ErrorKind::FaultPlainCommitment),
            (Kind::Fault(FaultKind::NonEraseRecord), ErrorKind::FaultNonEraseRecord),
            (Kind::Fault(FaultKind::DisposedMarkLost), ErrorKind::FaultDisposedMarkLost),
            (Kind::Fault(FaultKind::ErasureIncident), ErrorKind::FaultErasureIncident),
            (Kind::Fault(FaultKind::UnrecordableDecision), ErrorKind::FaultUnrecordableDecision),
            (Kind::Conflict(ConflictKind::ShardLate), ErrorKind::ConflictShardLate),
            (Kind::Conflict(ConflictKind::HoldGated), ErrorKind::ConflictHoldGated),
            (Kind::Conflict(ConflictKind::FenceRebuildConflict), ErrorKind::ConflictFenceRebuildConflict),
            (Kind::Conflict(ConflictKind::GlobalChanged), ErrorKind::ConflictGlobalChanged),
            (Kind::Conflict(ConflictKind::ReactionFiringNotPending), ErrorKind::ConflictReactionFiringNotPending),
            (Kind::Conflict(ConflictKind::ReactionSourcesRetired), ErrorKind::ConflictReactionSourcesRetired),
            (Kind::Forbidden(ForbiddenKind::NotOwner), ErrorKind::ForbiddenNotOwner),
            (Kind::Forbidden(ForbiddenKind::IdTaken), ErrorKind::ForbiddenIdTaken),
            (Kind::Forbidden(ForbiddenKind::GrantRootRotationNotAuthorized), ErrorKind::ForbiddenGrantRootRotationNotAuthorized),
            (Kind::Forbidden(ForbiddenKind::ProtectedRowUnreadable), ErrorKind::ForbiddenProtectedRowUnreadable),
            (Kind::Forbidden(ForbiddenKind::ConstraintAboveWriter), ErrorKind::ForbiddenConstraintAboveWriter),
            (Kind::Incorrect(IncorrectKind::LimitExceeded(NativeLimit::RowDeadlines)), ErrorKind::IncorrectLimitExceeded),
            (Kind::Incorrect(IncorrectKind::LimitExceeded(NativeLimit::SeriesBytes)), ErrorKind::IncorrectLimitExceeded),
            (Kind::Incorrect(IncorrectKind::LimitExceeded(NativeLimit::PinRead)), ErrorKind::IncorrectLimitExceeded),
            (Kind::Incorrect(IncorrectKind::LimitExceeded(NativeLimit::PinDurable)), ErrorKind::IncorrectLimitExceeded),
            (Kind::Incorrect(IncorrectKind::LimitExceeded(NativeLimit::PinSystem)), ErrorKind::IncorrectLimitExceeded),
            (Kind::Incorrect(IncorrectKind::LimitExceeded(NativeLimit::PinAccount)), ErrorKind::IncorrectLimitExceeded),
            (Kind::Unsupported(UnsupportedKind::Unsupported), ErrorKind::Unsupported),
            (Kind::Unsupported(UnsupportedKind::ReservationDisabled), ErrorKind::UnsupportedReservationDisabled),
            (Kind::Unsupported(UnsupportedKind::BehindSchema), ErrorKind::UnsupportedBehindSchema),
        ];
        let mut seen = std::collections::BTreeSet::new();
        for (kind, wire) in leaves {
            assert_eq!(wire_kind(&kind), wire, "{kind:?}");
            assert!(seen.insert(wire as i32) || wire == ErrorKind::IncorrectLimitExceeded, "{wire:?} names one leaf");
            let decoded = decode_error_bytes(&encode_error_bytes(&Anomaly::from_code(Code::new("rtdb.test/leaf", kind.clone()), "leaf"))).unwrap();
            assert_eq!(decoded.kind, kind);
            assert_eq!(decoded.limit(), kind.limit());
        }
    }

    #[test]
    fn reservation_stock_preserves_count_and_lease_time_and_requires_a_known_stock() {
        for stock in [ReservationStock::Count, ReservationStock::LeaseTime] {
            let kind = Kind::Conflict(ConflictKind::ReservationStockExhausted(ReservationStockExhaustion { stock }));
            let wire = encode_anomaly(&Anomaly::from_code(kind.code(), "Reservation stock exhausted"));
            assert_eq!(wire.kind, i32::from(ErrorKind::ConflictReservationStockExhausted));
            assert_eq!(decode_anomaly(&wire).kind, kind);
            assert_eq!(decode_anomaly(&Error { reservation_stock_exhausted: None, ..wire }).kind, Kind::Fault(FaultKind::Internal));
        }
    }

    #[test]
    fn an_overload_without_a_known_dimension_decodes_as_plain_busy() {
        let mut wire = encode_anomaly(&Anomaly::overloaded(Overload::Erase, "erase queue full"));
        assert_eq!(wire.overload, Some(WireOverload::Erase as i32));
        wire.overload = None;
        assert_eq!(decode_anomaly(&wire).kind, Kind::Busy(BusyKind::Busy));
    }
}
