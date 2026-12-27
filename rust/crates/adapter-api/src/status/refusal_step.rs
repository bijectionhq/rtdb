//! Typed Data refusal choices before protobuf encoding.

use rtdb_value::error::{BusyKind, ConflictKind, ReservationStock, Kind, LimitKind, NotFoundKind, Overload, RouteRefusal};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Pressure<'a> {
    Overloaded(Overload),
    SpanBusy,
    NoBirthPool,
    StagingExhausted,
    ErasureBehind,
    EraseStagingHeld,
    ErasureFenced,
    Busy(&'a str),
}

/// Only an explicit overload carries a dimension. Ordinary pressure retains its producer's code.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Overloaded <==> kind is Overloaded,
    kind matches BusyKind::Overloaded(dimension) ==> out == Pressure::Overloaded(dimension),
    out is SpanBusy <==> kind is SpanBusy,
    out is NoBirthPool <==> kind is NoBirthPool,
    out is StagingExhausted <==> kind is StagingExhausted,
    out is ErasureBehind <==> kind is ErasureBehind,
    out is EraseStagingHeld <==> kind is EraseStagingHeld,
    out is ErasureFenced <==> kind is ErasureFenced,
    out matches Pressure::Busy(producer) ==> producer == code,
))]
pub(super) fn pressure(kind: BusyKind, code: &str) -> Pressure<'_> {
    match kind {
        BusyKind::Overloaded(dimension) => Pressure::Overloaded(dimension),
        BusyKind::SpanBusy => Pressure::SpanBusy,
        BusyKind::NoBirthPool => Pressure::NoBirthPool,
        BusyKind::StagingExhausted => Pressure::StagingExhausted,
        BusyKind::ErasureBehind => Pressure::ErasureBehind,
        BusyKind::EraseStagingHeld => Pressure::EraseStagingHeld,
        BusyKind::ErasureFenced => Pressure::ErasureFenced,
        BusyKind::Busy | BusyKind::ResourceExhausted | BusyKind::BasisAhead | BusyKind::ErasurePending
        | BusyKind::FlushPressure | BusyKind::LogFull | BusyKind::NeedReads | BusyKind::UncertifiedCoverage
        | BusyKind::ParkUnsettled | BusyKind::FencesUnenrolled | BusyKind::FenceRegistersUnavailable
        | BusyKind::FenceRegisterBehind | BusyKind::FenceRegisterRebuilt | BusyKind::FenceCensusUnsettled => Pressure::Busy(code),
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Limit {
    Pins,
    Vector,
    Page,
    Deadlines,
    Series,
    Ordinary(LimitKind),
}

/// A diagnostic can specialize only the matching resource class.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Pins <==> (pins && (class is PinRead || class is PinDurable || class is PinSystem || class is PinAccount)),
    out is Vector <==> (vector && class is RowCount),
    out is Page <==> (page && class is MemoryBudget),
    out is Deadlines <==> class is RowDeadlines,
    out is Series <==> class is SeriesBytes,
    out matches Limit::Ordinary(original) ==> original == class,
))]
pub(super) fn limit(class: LimitKind, pins: bool, vector: bool, page: bool) -> Limit {
    match class {
        LimitKind::PinRead | LimitKind::PinDurable | LimitKind::PinSystem | LimitKind::PinAccount => {
            if pins { Limit::Pins } else { Limit::Ordinary(class) }
        }
        LimitKind::RowCount if vector => Limit::Vector,
        LimitKind::MemoryBudget if page => Limit::Page,
        LimitKind::RowDeadlines => Limit::Deadlines,
        LimitKind::SeriesBytes => Limit::Series,
        LimitKind::RowCount | LimitKind::MemoryBudget | LimitKind::Configuration | LimitKind::Program
        | LimitKind::MessageSize | LimitKind::RequestSize | LimitKind::QuerySpill | LimitKind::BatchSize
        | LimitKind::KeySize | LimitKind::RecordSize => Limit::Ordinary(class),
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum WriterConflict {
    Suspended,
    HeadMoved,
    CutUndone,
    Fenced,
    WriterEpochStale,
    Quarantined,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum BirthConflict {
    ForkReservationMissing,
    ForkAttachSelected,
    ForkDiscardSelected,
    ForkIdSpent,
    BirthEndedUnborn,
    BirthPoolUncovered,
    RestoreGivenUp,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum RowConflict<'a> {
    Erased(&'a Vec<u8>),
    UnitErasedSinceDecision,
    EraseRetired,
    Expired,
    RowAbsent,
    GenerationEnded,
    GenerationBelowFloor,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum QueryConflict {
    KeyConflict,
    AssertFailed,
    RankedContinuationStale,
    FusionImageConflict,
    IncarnationChanged,
    Duplicate,
    CapacityExceeded,
    ReservationStockExhausted(ReservationStock),
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum PublicationConflict {
    Unstated,
    EndedAt(u64),
    RetryUnverifiable(u64),
    RetryBirthRebound,
    RetryHistoryLost,
    RetryAnotherPlace,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum AdministrationConflict {
    PoolNotEmpty,
    PoolClosed,
    GrantRootRotationStale,
    NameTaken,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ConflictLeaf<'a> {
    Writer(WriterConflict),
    Birth(BirthConflict),
    Row(RowConflict<'a>),
    Query(QueryConflict),
    Publication(PublicationConflict),
    Administration(AdministrationConflict),
}

/// Only a staged terminal decision supplies a standing publication position.
/// An ordinary conflict falls through to retry and remedy classification.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match kind {
        ConflictKind::Suspended =>
            Some(ConflictLeaf::Writer(WriterConflict::Suspended)),
        ConflictKind::HeadMoved =>
            Some(ConflictLeaf::Writer(WriterConflict::HeadMoved)),
        ConflictKind::CutUndone =>
            Some(ConflictLeaf::Writer(WriterConflict::CutUndone)),
        ConflictKind::Fenced =>
            Some(ConflictLeaf::Writer(WriterConflict::Fenced)),
        ConflictKind::WriterEpochStale =>
            Some(ConflictLeaf::Writer(WriterConflict::WriterEpochStale)),
        ConflictKind::Quarantined =>
            Some(ConflictLeaf::Writer(WriterConflict::Quarantined)),
        ConflictKind::ForkReservationMissing =>
            Some(ConflictLeaf::Birth(BirthConflict::ForkReservationMissing)),
        ConflictKind::ForkAttachSelected =>
            Some(ConflictLeaf::Birth(BirthConflict::ForkAttachSelected)),
        ConflictKind::ForkDiscardSelected =>
            Some(ConflictLeaf::Birth(BirthConflict::ForkDiscardSelected)),
        ConflictKind::ForkIdSpent =>
            Some(ConflictLeaf::Birth(BirthConflict::ForkIdSpent)),
        ConflictKind::BirthEndedUnborn =>
            Some(ConflictLeaf::Birth(BirthConflict::BirthEndedUnborn)),
        ConflictKind::BirthPoolUncovered =>
            Some(ConflictLeaf::Birth(BirthConflict::BirthPoolUncovered)),
        ConflictKind::Erased { unit } =>
            Some(ConflictLeaf::Row(RowConflict::Erased(unit))),
        ConflictKind::UnitErasedSinceDecision =>
            Some(ConflictLeaf::Row(RowConflict::UnitErasedSinceDecision)),
        ConflictKind::EraseRetired =>
            Some(ConflictLeaf::Row(RowConflict::EraseRetired)),
        ConflictKind::Expired =>
            Some(ConflictLeaf::Row(RowConflict::Expired)),
        ConflictKind::RowAbsent =>
            Some(ConflictLeaf::Row(RowConflict::RowAbsent)),
        ConflictKind::GenerationEnded =>
            Some(ConflictLeaf::Row(RowConflict::GenerationEnded)),
        ConflictKind::GenerationBelowFloor =>
            Some(ConflictLeaf::Row(RowConflict::GenerationBelowFloor)),
        ConflictKind::KeyConflict =>
            Some(ConflictLeaf::Query(QueryConflict::KeyConflict)),
        ConflictKind::AssertFailed | ConflictKind::GlobalChanged =>
            Some(ConflictLeaf::Query(QueryConflict::AssertFailed)),
        ConflictKind::RankedContinuationStale =>
            Some(ConflictLeaf::Query(QueryConflict::RankedContinuationStale)),
        ConflictKind::FusionImageConflict =>
            Some(ConflictLeaf::Query(QueryConflict::FusionImageConflict)),
        ConflictKind::IncarnationChanged =>
            Some(ConflictLeaf::Query(QueryConflict::IncarnationChanged)),
        ConflictKind::Duplicate =>
            Some(ConflictLeaf::Query(QueryConflict::Duplicate)),
        ConflictKind::CapacityExceeded =>
            Some(ConflictLeaf::Query(QueryConflict::CapacityExceeded)),
        ConflictKind::ReservationStockExhausted(exhaustion) =>
            Some(ConflictLeaf::Query(QueryConflict::ReservationStockExhausted(exhaustion.stock))),
        ConflictKind::PublicationMoved { .. } | ConflictKind::FenceLineageSuperseded =>
            Some(ConflictLeaf::Publication(PublicationConflict::Unstated)),
        ConflictKind::PublicationAbandoned { position, .. } | ConflictKind::StagedErased { position, .. } | ConflictKind::StagedRestored { position, .. } =>
            Some(ConflictLeaf::Publication(PublicationConflict::EndedAt(*position))),
        ConflictKind::RetryUnverifiable { position } =>
            Some(ConflictLeaf::Publication(PublicationConflict::RetryUnverifiable(*position))),
        ConflictKind::RetryBirthRebound =>
            Some(ConflictLeaf::Publication(PublicationConflict::RetryBirthRebound)),
        ConflictKind::RetryHistoryLost =>
            Some(ConflictLeaf::Publication(PublicationConflict::RetryHistoryLost)),
        ConflictKind::RetryAnotherPlace =>
            Some(ConflictLeaf::Publication(PublicationConflict::RetryAnotherPlace)),
        ConflictKind::RestoreGivenUp =>
            Some(ConflictLeaf::Birth(BirthConflict::RestoreGivenUp)),
        ConflictKind::PoolNotEmpty =>
            Some(ConflictLeaf::Administration(AdministrationConflict::PoolNotEmpty)),
        ConflictKind::PoolClosed =>
            Some(ConflictLeaf::Administration(AdministrationConflict::PoolClosed)),
        ConflictKind::GrantRootRotationStale =>
            Some(ConflictLeaf::Administration(AdministrationConflict::GrantRootRotationStale)),
        ConflictKind::NameTaken =>
            Some(ConflictLeaf::Administration(AdministrationConflict::NameTaken)),
        ConflictKind::Conflict | ConflictKind::OptimisticConflict | ConflictKind::SerializationFailure
        | ConflictKind::PreparedQueryOutOfDate | ConflictKind::ReadExpired | ConflictKind::LedgerOvertaken
        | ConflictKind::ClockRefused | ConflictKind::SuccessorMoved | ConflictKind::LossRefuted
        | ConflictKind::StandingState | ConflictKind::ShardLate | ConflictKind::FenceValueChanged
        | ConflictKind::FencesUnconfirmed | ConflictKind::HoldGated | ConflictKind::FenceRebuildConflict => None,
    },
))]
pub(super) fn conflict_leaf(kind: &ConflictKind) -> Option<ConflictLeaf<'_>> {
    match kind {
        ConflictKind::Suspended =>
            Some(ConflictLeaf::Writer(WriterConflict::Suspended)),
        ConflictKind::HeadMoved =>
            Some(ConflictLeaf::Writer(WriterConflict::HeadMoved)),
        ConflictKind::CutUndone =>
            Some(ConflictLeaf::Writer(WriterConflict::CutUndone)),
        ConflictKind::Fenced =>
            Some(ConflictLeaf::Writer(WriterConflict::Fenced)),
        ConflictKind::WriterEpochStale =>
            Some(ConflictLeaf::Writer(WriterConflict::WriterEpochStale)),
        ConflictKind::Quarantined =>
            Some(ConflictLeaf::Writer(WriterConflict::Quarantined)),
        ConflictKind::ForkReservationMissing =>
            Some(ConflictLeaf::Birth(BirthConflict::ForkReservationMissing)),
        ConflictKind::ForkAttachSelected =>
            Some(ConflictLeaf::Birth(BirthConflict::ForkAttachSelected)),
        ConflictKind::ForkDiscardSelected =>
            Some(ConflictLeaf::Birth(BirthConflict::ForkDiscardSelected)),
        ConflictKind::ForkIdSpent =>
            Some(ConflictLeaf::Birth(BirthConflict::ForkIdSpent)),
        ConflictKind::BirthEndedUnborn =>
            Some(ConflictLeaf::Birth(BirthConflict::BirthEndedUnborn)),
        ConflictKind::BirthPoolUncovered =>
            Some(ConflictLeaf::Birth(BirthConflict::BirthPoolUncovered)),
        ConflictKind::Erased { unit } =>
            Some(ConflictLeaf::Row(RowConflict::Erased(unit))),
        ConflictKind::UnitErasedSinceDecision =>
            Some(ConflictLeaf::Row(RowConflict::UnitErasedSinceDecision)),
        ConflictKind::EraseRetired =>
            Some(ConflictLeaf::Row(RowConflict::EraseRetired)),
        ConflictKind::Expired =>
            Some(ConflictLeaf::Row(RowConflict::Expired)),
        ConflictKind::RowAbsent =>
            Some(ConflictLeaf::Row(RowConflict::RowAbsent)),
        ConflictKind::GenerationEnded =>
            Some(ConflictLeaf::Row(RowConflict::GenerationEnded)),
        ConflictKind::GenerationBelowFloor =>
            Some(ConflictLeaf::Row(RowConflict::GenerationBelowFloor)),
        ConflictKind::KeyConflict =>
            Some(ConflictLeaf::Query(QueryConflict::KeyConflict)),
        ConflictKind::AssertFailed | ConflictKind::GlobalChanged =>
            Some(ConflictLeaf::Query(QueryConflict::AssertFailed)),
        ConflictKind::RankedContinuationStale =>
            Some(ConflictLeaf::Query(QueryConflict::RankedContinuationStale)),
        ConflictKind::FusionImageConflict =>
            Some(ConflictLeaf::Query(QueryConflict::FusionImageConflict)),
        ConflictKind::IncarnationChanged =>
            Some(ConflictLeaf::Query(QueryConflict::IncarnationChanged)),
        ConflictKind::Duplicate =>
            Some(ConflictLeaf::Query(QueryConflict::Duplicate)),
        ConflictKind::CapacityExceeded =>
            Some(ConflictLeaf::Query(QueryConflict::CapacityExceeded)),
        ConflictKind::ReservationStockExhausted(exhaustion) =>
            Some(ConflictLeaf::Query(QueryConflict::ReservationStockExhausted(exhaustion.stock))),
        ConflictKind::PublicationMoved { .. } | ConflictKind::FenceLineageSuperseded =>
            Some(ConflictLeaf::Publication(PublicationConflict::Unstated)),
        ConflictKind::PublicationAbandoned { position, .. } | ConflictKind::StagedErased { position, .. } | ConflictKind::StagedRestored { position, .. } =>
            Some(ConflictLeaf::Publication(PublicationConflict::EndedAt(*position))),
        ConflictKind::RetryUnverifiable { position } =>
            Some(ConflictLeaf::Publication(PublicationConflict::RetryUnverifiable(*position))),
        ConflictKind::RetryBirthRebound =>
            Some(ConflictLeaf::Publication(PublicationConflict::RetryBirthRebound)),
        ConflictKind::RetryHistoryLost =>
            Some(ConflictLeaf::Publication(PublicationConflict::RetryHistoryLost)),
        ConflictKind::RetryAnotherPlace =>
            Some(ConflictLeaf::Publication(PublicationConflict::RetryAnotherPlace)),
        ConflictKind::RestoreGivenUp =>
            Some(ConflictLeaf::Birth(BirthConflict::RestoreGivenUp)),
        ConflictKind::PoolNotEmpty =>
            Some(ConflictLeaf::Administration(AdministrationConflict::PoolNotEmpty)),
        ConflictKind::PoolClosed =>
            Some(ConflictLeaf::Administration(AdministrationConflict::PoolClosed)),
        ConflictKind::GrantRootRotationStale =>
            Some(ConflictLeaf::Administration(AdministrationConflict::GrantRootRotationStale)),
        ConflictKind::NameTaken =>
            Some(ConflictLeaf::Administration(AdministrationConflict::NameTaken)),
        ConflictKind::Conflict | ConflictKind::OptimisticConflict | ConflictKind::SerializationFailure
        | ConflictKind::PreparedQueryOutOfDate | ConflictKind::ReadExpired | ConflictKind::LedgerOvertaken
        | ConflictKind::ClockRefused | ConflictKind::SuccessorMoved | ConflictKind::LossRefuted
        | ConflictKind::StandingState | ConflictKind::ShardLate | ConflictKind::FenceValueChanged
        | ConflictKind::FencesUnconfirmed | ConflictKind::HoldGated | ConflictKind::FenceRebuildConflict => None,
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum RequestFallback {
    Conflict,
    Incorrect,
    Forbidden,
    NotFound(NotFoundKind),
    Unsupported,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Fallback {
    Busy(BusyKind),
    Request(RequestFallback),
    Gone,
    Unavailable,
    Cancelled,
    Internal,
}

/// A route that left the named pool needs resolution. Other route failures are unavailable.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Busy <==> (*kind) is Busy,
    *kind matches Kind::Busy(busy) ==> out == Fallback::Busy(busy),
    out == Fallback::Request(RequestFallback::Conflict) <==> (*kind) is Conflict,
    out == Fallback::Request(RequestFallback::Incorrect) <==> (*kind) is Incorrect,
    out == Fallback::Request(RequestFallback::Forbidden) <==> (*kind) is Forbidden,
    out matches Fallback::Request(RequestFallback::NotFound(_)) <==> (*kind) is NotFound,
    *kind matches Kind::NotFound(missing) ==> out == Fallback::Request(RequestFallback::NotFound(missing)),
    out is Gone <==> (*kind).left(),
    out == Fallback::Request(RequestFallback::Unsupported) <==> (*kind) is Unsupported,
    out is Unavailable <==> ((*kind) is Unavailable || ((*kind) is Route && !(*kind).left())),
    out is Cancelled <==> (*kind) is Interrupted,
    out is Internal <==> (*kind) is Fault,
))]
pub(super) fn fallback(kind: &Kind) -> Fallback {
    match kind {
        Kind::Busy(busy) => Fallback::Busy(*busy),
        Kind::Conflict(_) => Fallback::Request(RequestFallback::Conflict),
        Kind::Incorrect(_) => Fallback::Request(RequestFallback::Incorrect),
        Kind::Forbidden(_) => Fallback::Request(RequestFallback::Forbidden),
        Kind::NotFound(missing) => Fallback::Request(RequestFallback::NotFound(*missing)),
        Kind::Route(RouteRefusal::Gone | RouteRefusal::Moved { .. }) => Fallback::Gone,
        Kind::Unsupported(_) => Fallback::Request(RequestFallback::Unsupported),
        Kind::Unavailable(_) | Kind::Route(RouteRefusal::NotHere { .. } | RouteRefusal::WriterClosing
            | RouteRefusal::NoWriter | RouteRefusal::NotSeat) => Fallback::Unavailable,
        Kind::Interrupted(_) => Fallback::Cancelled,
        Kind::Fault(_) => Fallback::Internal,
    }
}

/// Evidence admission may advertise a missing feature only for an unsupported operation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (*kind) is Unsupported,
    out matches Some(feature) ==> feature == name,
))]
pub(super) fn evidence_feature<'a>(kind: &Kind, name: &'a str) -> Option<&'a str> {
    if matches!(kind, Kind::Unsupported(_)) { Some(name) } else { None }
}
