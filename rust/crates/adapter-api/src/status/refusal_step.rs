//! Typed Data refusal choices before protobuf encoding.

use rtdb_value::error::public;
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
    out is SpanBusy <==> (kind is Busy && detail == Some(public::SPAN_BUSY)),
    out is NoBirthPool <==> (kind is Busy && detail == Some(public::NO_BIRTH_POOL)),
    out is StagingExhausted <==> (kind is Busy && detail == Some(public::STAGING_EXHAUSTED)),
    out is ErasureBehind <==> (kind is Busy && detail == Some(public::ERASURE_BEHIND)),
    out is EraseStagingHeld <==> (kind is Busy && detail == Some(public::ERASE_STAGING_HELD)),
    out is ErasureFenced <==> (kind is Busy && detail == Some(public::ERASURE_FENCED)),
    out matches Pressure::Busy(producer) ==> producer == code,
))]
pub(super) fn pressure(kind: BusyKind, detail: Option<public::Detail>, code: &str) -> Pressure<'_> {
    match kind {
        BusyKind::Overloaded(dimension) => Pressure::Overloaded(dimension),
        BusyKind::Busy => match detail {
            Some(public::SPAN_BUSY) => Pressure::SpanBusy,
            Some(public::NO_BIRTH_POOL) => Pressure::NoBirthPool,
            Some(public::STAGING_EXHAUSTED) => Pressure::StagingExhausted,
            Some(public::ERASURE_BEHIND) => Pressure::ErasureBehind,
            Some(public::ERASE_STAGING_HELD) => Pressure::EraseStagingHeld,
            Some(public::ERASURE_FENCED) => Pressure::ErasureFenced,
            _ => Pressure::Busy(code),
        },
        BusyKind::ResourceExhausted => Pressure::Busy(code),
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
    out == match (kind, detail) {
        (ConflictKind::Conflict, Some(public::SUSPENDED)) => Some(ConflictLeaf::Writer(WriterConflict::Suspended)),
        (ConflictKind::Conflict, Some(public::HEAD_MOVED)) => Some(ConflictLeaf::Writer(WriterConflict::HeadMoved)),
        (ConflictKind::CutUndone, _) => Some(ConflictLeaf::Writer(WriterConflict::CutUndone)),
        (ConflictKind::Fenced, _) => Some(ConflictLeaf::Writer(WriterConflict::Fenced)),
        (ConflictKind::Conflict, Some(public::WRITER_EPOCH_STALE)) => Some(ConflictLeaf::Writer(WriterConflict::WriterEpochStale)),
        (ConflictKind::Conflict, Some(public::QUARANTINED)) => Some(ConflictLeaf::Writer(WriterConflict::Quarantined)),
        (ConflictKind::Conflict, Some(public::FORK_RESERVATION_MISSING)) => Some(ConflictLeaf::Birth(BirthConflict::ForkReservationMissing)),
        (ConflictKind::Conflict, Some(public::FORK_ATTACH_SELECTED)) => Some(ConflictLeaf::Birth(BirthConflict::ForkAttachSelected)),
        (ConflictKind::Conflict, Some(public::FORK_DISCARD_SELECTED)) => Some(ConflictLeaf::Birth(BirthConflict::ForkDiscardSelected)),
        (ConflictKind::Conflict, Some(public::FORK_ID_SPENT)) => Some(ConflictLeaf::Birth(BirthConflict::ForkIdSpent)),
        (ConflictKind::Conflict, Some(public::BIRTH_ENDED_UNBORN)) => Some(ConflictLeaf::Birth(BirthConflict::BirthEndedUnborn)),
        (ConflictKind::BirthPoolUncovered, _) => Some(ConflictLeaf::Birth(BirthConflict::BirthPoolUncovered)),
        (ConflictKind::Erased { unit }, _) => Some(ConflictLeaf::Row(RowConflict::Erased(unit))),
        (ConflictKind::Conflict, Some(public::UNIT_ERASED_SINCE_DECISION)) => Some(ConflictLeaf::Row(RowConflict::UnitErasedSinceDecision)),
        (ConflictKind::EraseRetired, _) => Some(ConflictLeaf::Row(RowConflict::EraseRetired)),
        (ConflictKind::Conflict, Some(public::EXPIRED)) => Some(ConflictLeaf::Row(RowConflict::Expired)),
        (ConflictKind::Conflict, Some(public::ROW_ABSENT)) => Some(ConflictLeaf::Row(RowConflict::RowAbsent)),
        (ConflictKind::Conflict, Some(public::GENERATION_ENDED)) => Some(ConflictLeaf::Row(RowConflict::GenerationEnded)),
        (ConflictKind::Conflict, Some(public::GENERATION_BELOW_FLOOR)) => Some(ConflictLeaf::Row(RowConflict::GenerationBelowFloor)),
        (ConflictKind::Conflict, Some(public::KEY_CONFLICT)) => Some(ConflictLeaf::Query(QueryConflict::KeyConflict)),
        (ConflictKind::Conflict, Some(public::ASSERT_FAILED)) | (ConflictKind::Conflict, Some(public::GLOBAL_CHANGED)) => Some(ConflictLeaf::Query(QueryConflict::AssertFailed)),
        (ConflictKind::RankedContinuationStale, _) => Some(ConflictLeaf::Query(QueryConflict::RankedContinuationStale)),
        (ConflictKind::Conflict, Some(public::FUSION_IMAGE_CONFLICT)) => Some(ConflictLeaf::Query(QueryConflict::FusionImageConflict)),
        (ConflictKind::IncarnationChanged, _) => Some(ConflictLeaf::Query(QueryConflict::IncarnationChanged)),
        (ConflictKind::Conflict, Some(public::DUPLICATE)) => Some(ConflictLeaf::Query(QueryConflict::Duplicate)),
        (ConflictKind::Conflict, Some(public::CAPACITY_EXCEEDED)) => Some(ConflictLeaf::Query(QueryConflict::CapacityExceeded)),
        (ConflictKind::ReservationStockExhausted(exhaustion), _) => Some(ConflictLeaf::Query(QueryConflict::ReservationStockExhausted(exhaustion.stock))),
        (ConflictKind::PublicationMoved { .. }, _) | (ConflictKind::Conflict, Some(public::FENCE_LINEAGE_SUPERSEDED)) => Some(ConflictLeaf::Publication(PublicationConflict::Unstated)),
        (ConflictKind::PublicationAbandoned { position, .. }, _) | (ConflictKind::StagedErased { position, .. }, _) | (ConflictKind::StagedRestored { position, .. }, _) => Some(ConflictLeaf::Publication(PublicationConflict::EndedAt(*position))),
        (ConflictKind::RetryUnverifiable { position }, _) => Some(ConflictLeaf::Publication(PublicationConflict::RetryUnverifiable(*position))),
        (ConflictKind::Conflict, Some(public::RETRY_BIRTH_REBOUND)) => Some(ConflictLeaf::Publication(PublicationConflict::RetryBirthRebound)),
        (ConflictKind::RetryHistoryLost, _) => Some(ConflictLeaf::Publication(PublicationConflict::RetryHistoryLost)),
        (ConflictKind::RetryAnotherPlace, _) => Some(ConflictLeaf::Publication(PublicationConflict::RetryAnotherPlace)),
        (ConflictKind::Conflict, Some(public::RESTORE_GIVEN_UP)) => Some(ConflictLeaf::Birth(BirthConflict::RestoreGivenUp)),
        (ConflictKind::Conflict, Some(public::POOL_NOT_EMPTY)) => Some(ConflictLeaf::Administration(AdministrationConflict::PoolNotEmpty)),
        (ConflictKind::Conflict, Some(public::POOL_CLOSED)) => Some(ConflictLeaf::Administration(AdministrationConflict::PoolClosed)),
        (ConflictKind::Conflict, Some(public::GRANT_ROOT_ROTATION_STALE)) => Some(ConflictLeaf::Administration(AdministrationConflict::GrantRootRotationStale)),
        (ConflictKind::Conflict, Some(public::NAME_TAKEN)) => Some(ConflictLeaf::Administration(AdministrationConflict::NameTaken)),
        _ => None,
    },
))]
pub(super) fn conflict_leaf(kind: &ConflictKind, detail: Option<public::Detail>) -> Option<ConflictLeaf<'_>> {
    match (kind, detail) {
        (ConflictKind::Conflict, Some(public::SUSPENDED)) => Some(ConflictLeaf::Writer(WriterConflict::Suspended)),
        (ConflictKind::Conflict, Some(public::HEAD_MOVED)) => Some(ConflictLeaf::Writer(WriterConflict::HeadMoved)),
        (ConflictKind::CutUndone, _) => Some(ConflictLeaf::Writer(WriterConflict::CutUndone)),
        (ConflictKind::Fenced, _) => Some(ConflictLeaf::Writer(WriterConflict::Fenced)),
        (ConflictKind::Conflict, Some(public::WRITER_EPOCH_STALE)) => Some(ConflictLeaf::Writer(WriterConflict::WriterEpochStale)),
        (ConflictKind::Conflict, Some(public::QUARANTINED)) => Some(ConflictLeaf::Writer(WriterConflict::Quarantined)),
        (ConflictKind::Conflict, Some(public::FORK_RESERVATION_MISSING)) => Some(ConflictLeaf::Birth(BirthConflict::ForkReservationMissing)),
        (ConflictKind::Conflict, Some(public::FORK_ATTACH_SELECTED)) => Some(ConflictLeaf::Birth(BirthConflict::ForkAttachSelected)),
        (ConflictKind::Conflict, Some(public::FORK_DISCARD_SELECTED)) => Some(ConflictLeaf::Birth(BirthConflict::ForkDiscardSelected)),
        (ConflictKind::Conflict, Some(public::FORK_ID_SPENT)) => Some(ConflictLeaf::Birth(BirthConflict::ForkIdSpent)),
        (ConflictKind::Conflict, Some(public::BIRTH_ENDED_UNBORN)) => Some(ConflictLeaf::Birth(BirthConflict::BirthEndedUnborn)),
        (ConflictKind::BirthPoolUncovered, _) => Some(ConflictLeaf::Birth(BirthConflict::BirthPoolUncovered)),
        (ConflictKind::Erased { unit }, _) => Some(ConflictLeaf::Row(RowConflict::Erased(unit))),
        (ConflictKind::Conflict, Some(public::UNIT_ERASED_SINCE_DECISION)) => Some(ConflictLeaf::Row(RowConflict::UnitErasedSinceDecision)),
        (ConflictKind::EraseRetired, _) => Some(ConflictLeaf::Row(RowConflict::EraseRetired)),
        (ConflictKind::Conflict, Some(public::EXPIRED)) => Some(ConflictLeaf::Row(RowConflict::Expired)),
        (ConflictKind::Conflict, Some(public::ROW_ABSENT)) => Some(ConflictLeaf::Row(RowConflict::RowAbsent)),
        (ConflictKind::Conflict, Some(public::GENERATION_ENDED)) => Some(ConflictLeaf::Row(RowConflict::GenerationEnded)),
        (ConflictKind::Conflict, Some(public::GENERATION_BELOW_FLOOR)) => Some(ConflictLeaf::Row(RowConflict::GenerationBelowFloor)),
        (ConflictKind::Conflict, Some(public::KEY_CONFLICT)) => Some(ConflictLeaf::Query(QueryConflict::KeyConflict)),
        (ConflictKind::Conflict, Some(public::ASSERT_FAILED)) | (ConflictKind::Conflict, Some(public::GLOBAL_CHANGED)) => Some(ConflictLeaf::Query(QueryConflict::AssertFailed)),
        (ConflictKind::RankedContinuationStale, _) => Some(ConflictLeaf::Query(QueryConflict::RankedContinuationStale)),
        (ConflictKind::Conflict, Some(public::FUSION_IMAGE_CONFLICT)) => Some(ConflictLeaf::Query(QueryConflict::FusionImageConflict)),
        (ConflictKind::IncarnationChanged, _) => Some(ConflictLeaf::Query(QueryConflict::IncarnationChanged)),
        (ConflictKind::Conflict, Some(public::DUPLICATE)) => Some(ConflictLeaf::Query(QueryConflict::Duplicate)),
        (ConflictKind::Conflict, Some(public::CAPACITY_EXCEEDED)) => Some(ConflictLeaf::Query(QueryConflict::CapacityExceeded)),
        (ConflictKind::ReservationStockExhausted(exhaustion), _) => Some(ConflictLeaf::Query(QueryConflict::ReservationStockExhausted(exhaustion.stock))),
        (ConflictKind::PublicationMoved { .. }, _) | (ConflictKind::Conflict, Some(public::FENCE_LINEAGE_SUPERSEDED)) => Some(ConflictLeaf::Publication(PublicationConflict::Unstated)),
        (ConflictKind::PublicationAbandoned { position, .. }, _) | (ConflictKind::StagedErased { position, .. }, _) | (ConflictKind::StagedRestored { position, .. }, _) => Some(ConflictLeaf::Publication(PublicationConflict::EndedAt(*position))),
        (ConflictKind::RetryUnverifiable { position }, _) => Some(ConflictLeaf::Publication(PublicationConflict::RetryUnverifiable(*position))),
        (ConflictKind::Conflict, Some(public::RETRY_BIRTH_REBOUND)) => Some(ConflictLeaf::Publication(PublicationConflict::RetryBirthRebound)),
        (ConflictKind::RetryHistoryLost, _) => Some(ConflictLeaf::Publication(PublicationConflict::RetryHistoryLost)),
        (ConflictKind::RetryAnotherPlace, _) => Some(ConflictLeaf::Publication(PublicationConflict::RetryAnotherPlace)),
        (ConflictKind::Conflict, Some(public::RESTORE_GIVEN_UP)) => Some(ConflictLeaf::Birth(BirthConflict::RestoreGivenUp)),
        (ConflictKind::Conflict, Some(public::POOL_NOT_EMPTY)) => Some(ConflictLeaf::Administration(AdministrationConflict::PoolNotEmpty)),
        (ConflictKind::Conflict, Some(public::POOL_CLOSED)) => Some(ConflictLeaf::Administration(AdministrationConflict::PoolClosed)),
        (ConflictKind::Conflict, Some(public::GRANT_ROOT_ROTATION_STALE)) => Some(ConflictLeaf::Administration(AdministrationConflict::GrantRootRotationStale)),
        (ConflictKind::Conflict, Some(public::NAME_TAKEN)) => Some(ConflictLeaf::Administration(AdministrationConflict::NameTaken)),
        _ => None,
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
