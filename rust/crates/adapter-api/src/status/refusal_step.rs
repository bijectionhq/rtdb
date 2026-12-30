//! Typed Data refusal choices before protobuf encoding.

use rtdb_value::error::public;
use rtdb_value::error::{BusyKind, ConflictKind, FaultKind, ForbiddenKind, IncorrectKind, InterruptedKind, Kind, LimitKind, NotFoundKind, Overload, RouteRefusal, UnavailableKind};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
broadcast use public::Detail::of_wire_injective;
}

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
    out is SpanBusy <==> (kind is Busy && detail == Some(public::Detail::of_wire(154))),
    out is NoBirthPool <==> (kind is Busy && detail == Some(public::Detail::of_wire(202))),
    out is StagingExhausted <==> (kind is Busy && detail == Some(public::Detail::of_wire(134))),
    out is ErasureBehind <==> (kind is Busy && detail == Some(public::Detail::of_wire(138))),
    out is EraseStagingHeld <==> (kind is Busy && detail == Some(public::Detail::of_wire(139))),
    out is ErasureFenced <==> (kind is Busy && detail == Some(public::Detail::of_wire(157))),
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
    Context(LimitKind),
    Ordinary(LimitKind),
}

/// Only row and series refusals read a numeric limit from context.
/// A vector work diagnostic takes precedence over a row bound.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Pins <==> (pins && (class is PinCount)),
    out is Vector <==> (vector && class is RowCount),
    out is Page <==> (page && class is MemoryBudget),
    out is Context <==> (class is SeriesBytes || (class is RowCount && !vector)),
    out matches Limit::Context(original) ==> original == class,
    out matches Limit::Ordinary(original) ==> original == class,
))]
pub(super) fn limit_step(class: LimitKind, pins: bool, vector: bool, page: bool) -> Limit {
    match class {
        LimitKind::PinCount => {
            if pins { Limit::Pins } else { Limit::Ordinary(class) }
        }
        LimitKind::RowCount if vector => Limit::Vector,
        LimitKind::MemoryBudget if page => Limit::Page,
        LimitKind::RowCount | LimitKind::SeriesBytes => Limit::Context(class),
        LimitKind::MemoryBudget | LimitKind::Configuration | LimitKind::Program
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
        ConflictKind::Conflict =>
            if detail == Some(public::Detail::of_wire(28)) { Some(ConflictLeaf::Writer(WriterConflict::Suspended)) }
            else if detail == Some(public::Detail::of_wire(29)) { Some(ConflictLeaf::Writer(WriterConflict::HeadMoved)) }
            else if detail == Some(public::Detail::of_wire(61)) { Some(ConflictLeaf::Writer(WriterConflict::WriterEpochStale)) }
            else if detail == Some(public::Detail::of_wire(62)) { Some(ConflictLeaf::Writer(WriterConflict::Quarantined)) }
            else if detail == Some(public::Detail::of_wire(196)) { Some(ConflictLeaf::Birth(BirthConflict::ForkIdSpent)) }
            else if detail == Some(public::Detail::of_wire(199)) { Some(ConflictLeaf::Birth(BirthConflict::BirthEndedUnborn)) }
            else if detail == Some(public::Detail::of_wire(137)) { Some(ConflictLeaf::Row(RowConflict::UnitErasedSinceDecision)) }
            else if detail == Some(public::Detail::of_wire(96)) { Some(ConflictLeaf::Row(RowConflict::Expired)) }
            else if detail == Some(public::Detail::of_wire(132)) { Some(ConflictLeaf::Row(RowConflict::GenerationEnded)) }
            else if detail == Some(public::Detail::of_wire(142)) { Some(ConflictLeaf::Row(RowConflict::GenerationBelowFloor)) }
            else if detail == Some(public::Detail::of_wire(27)) { Some(ConflictLeaf::Query(QueryConflict::KeyConflict)) }
            else if detail == Some(public::Detail::of_wire(24)) || detail == Some(public::Detail::of_wire(102)) { Some(ConflictLeaf::Query(QueryConflict::AssertFailed)) }
            else if detail == Some(public::Detail::of_wire(168)) { Some(ConflictLeaf::Query(QueryConflict::FusionImageConflict)) }
            else if detail == Some(public::Detail::of_wire(136)) { Some(ConflictLeaf::Query(QueryConflict::Duplicate)) }
            else if detail == Some(public::Detail::of_wire(129)) { Some(ConflictLeaf::Query(QueryConflict::CapacityExceeded)) }
            else if detail == Some(public::Detail::of_wire(181)) { Some(ConflictLeaf::Publication(PublicationConflict::RetryBirthRebound)) }
            else if detail == Some(public::Detail::of_wire(197)) { Some(ConflictLeaf::Birth(BirthConflict::RestoreGivenUp)) }
            else if detail == Some(public::Detail::of_wire(121)) { Some(ConflictLeaf::Administration(AdministrationConflict::PoolNotEmpty)) }
            else if detail == Some(public::Detail::of_wire(122)) { Some(ConflictLeaf::Administration(AdministrationConflict::PoolClosed)) }
            else if detail == Some(public::Detail::of_wire(123)) { Some(ConflictLeaf::Administration(AdministrationConflict::GrantRootRotationStale)) }
            else if detail == Some(public::Detail::of_wire(63)) { Some(ConflictLeaf::Administration(AdministrationConflict::NameTaken)) }
            else { None },
        ConflictKind::CutUndone => Some(ConflictLeaf::Writer(WriterConflict::CutUndone)),
        ConflictKind::Fenced => Some(ConflictLeaf::Writer(WriterConflict::Fenced)),
        ConflictKind::BirthPoolUncovered => Some(ConflictLeaf::Birth(BirthConflict::BirthPoolUncovered)),
        ConflictKind::Erased { unit } => Some(ConflictLeaf::Row(RowConflict::Erased(unit))),
        ConflictKind::EraseRetired => Some(ConflictLeaf::Row(RowConflict::EraseRetired)),
        ConflictKind::RankedContinuationStale => Some(ConflictLeaf::Query(QueryConflict::RankedContinuationStale)),
        ConflictKind::IncarnationChanged => Some(ConflictLeaf::Query(QueryConflict::IncarnationChanged)),
        ConflictKind::PublicationMoved { .. } => Some(ConflictLeaf::Publication(PublicationConflict::Unstated)),
        ConflictKind::PublicationAbandoned { position, .. } | ConflictKind::StagedErased { position, .. } | ConflictKind::StagedRestored { position, .. } => Some(ConflictLeaf::Publication(PublicationConflict::EndedAt(*position))),
        ConflictKind::RetryUnverifiable { position } => Some(ConflictLeaf::Publication(PublicationConflict::RetryUnverifiable(*position))),
        ConflictKind::RetryHistoryLost => Some(ConflictLeaf::Publication(PublicationConflict::RetryHistoryLost)),
        ConflictKind::RetryAnotherPlace => Some(ConflictLeaf::Publication(PublicationConflict::RetryAnotherPlace)),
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
        (ConflictKind::Conflict, Some(public::FORK_ID_SPENT)) => Some(ConflictLeaf::Birth(BirthConflict::ForkIdSpent)),
        (ConflictKind::Conflict, Some(public::BIRTH_ENDED_UNBORN)) => Some(ConflictLeaf::Birth(BirthConflict::BirthEndedUnborn)),
        (ConflictKind::BirthPoolUncovered, _) => Some(ConflictLeaf::Birth(BirthConflict::BirthPoolUncovered)),
        (ConflictKind::Erased { unit }, _) => Some(ConflictLeaf::Row(RowConflict::Erased(unit))),
        (ConflictKind::Conflict, Some(public::UNIT_ERASED_SINCE_DECISION)) => Some(ConflictLeaf::Row(RowConflict::UnitErasedSinceDecision)),
        (ConflictKind::EraseRetired, _) => Some(ConflictLeaf::Row(RowConflict::EraseRetired)),
        (ConflictKind::Conflict, Some(public::EXPIRED)) => Some(ConflictLeaf::Row(RowConflict::Expired)),
        (ConflictKind::Conflict, Some(public::GENERATION_ENDED)) => Some(ConflictLeaf::Row(RowConflict::GenerationEnded)),
        (ConflictKind::Conflict, Some(public::GENERATION_BELOW_FLOOR)) => Some(ConflictLeaf::Row(RowConflict::GenerationBelowFloor)),
        (ConflictKind::Conflict, Some(public::KEY_CONFLICT)) => Some(ConflictLeaf::Query(QueryConflict::KeyConflict)),
        (ConflictKind::Conflict, Some(public::ASSERT_FAILED)) | (ConflictKind::Conflict, Some(public::GLOBAL_CHANGED)) => Some(ConflictLeaf::Query(QueryConflict::AssertFailed)),
        (ConflictKind::RankedContinuationStale, _) => Some(ConflictLeaf::Query(QueryConflict::RankedContinuationStale)),
        (ConflictKind::Conflict, Some(public::FUSION_IMAGE_CONFLICT)) => Some(ConflictLeaf::Query(QueryConflict::FusionImageConflict)),
        (ConflictKind::IncarnationChanged, _) => Some(ConflictLeaf::Query(QueryConflict::IncarnationChanged)),
        (ConflictKind::Conflict, Some(public::DUPLICATE)) => Some(ConflictLeaf::Query(QueryConflict::Duplicate)),
        (ConflictKind::Conflict, Some(public::CAPACITY_EXCEEDED)) => Some(ConflictLeaf::Query(QueryConflict::CapacityExceeded)),
        (ConflictKind::PublicationMoved { .. }, _) => Some(ConflictLeaf::Publication(PublicationConflict::Unstated)),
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
pub(super) enum NonBusy<'a, T> {
    Early(T),
    Conflict(&'a ConflictKind),
    Incorrect(IncorrectKind),
    Forbidden(ForbiddenKind),
    NotFound(NotFoundKind),
    Service,
}

/// A route or feature refusal takes precedence over every request family.
/// The selected renderer receives the original kind, including any conflict evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match early {
        Some(reason) => out == NonBusy::Early(reason),
        None => match *kind {
            Kind::Conflict(conflict) => out matches NonBusy::Conflict(original) && *original == conflict,
            Kind::Incorrect(incorrect) => out == NonBusy::Incorrect(incorrect),
            Kind::Forbidden(forbidden) => out == NonBusy::Forbidden(forbidden),
            Kind::NotFound(missing) => out == NonBusy::NotFound(missing),
            _ => out is Service,
        },
    },
))]
pub(super) fn non_busy_step<T>(early: Option<T>, kind: &Kind) -> NonBusy<'_, T> {
    if let Some(reason) = early {
        return NonBusy::Early(reason);
    }
    match kind {
        Kind::Conflict(conflict) => NonBusy::Conflict(conflict),
        Kind::Incorrect(incorrect) => NonBusy::Incorrect(*incorrect),
        Kind::Forbidden(forbidden) => NonBusy::Forbidden(*forbidden),
        Kind::NotFound(missing) => NonBusy::NotFound(*missing),
        Kind::Unsupported(_) | Kind::Busy(_) | Kind::Unavailable(_) | Kind::Interrupted(_)
        | Kind::Fault(_) | Kind::Route(_) => NonBusy::Service,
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

/// A specific refusal, class or diagnostic field takes precedence even when its value is empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match detail { Some(value) => value, None => fallback },
))]
pub(super) fn specific_step<T>(detail: Option<T>, fallback: T) -> T {
    match detail {
        Some(value) => value,
        None => fallback,
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum QueryLeaf {
    Predicate, Unbounded, Witness, Aggregate, Pin, Window, Limit(LimitKind), Invalid,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn query_reason(detail: Option<public::Detail>, kind: IncorrectKind) -> QueryLeaf {
    if detail == Some(public::Detail::of_wire(51)) { QueryLeaf::Predicate }
        else if kind is RowPageUnbounded { QueryLeaf::Unbounded }
        else if detail == Some(public::Detail::of_wire(126)) { QueryLeaf::Witness }
        else if detail == Some(public::Detail::of_wire(127)) { QueryLeaf::Aggregate }
        else if detail == Some(public::Detail::of_wire(52)) { QueryLeaf::Pin }
        else if detail == Some(public::Detail::of_wire(53)) { QueryLeaf::Window }
        else { match kind {
            IncorrectKind::LimitExceeded(class) => QueryLeaf::Limit(class),
            _ => QueryLeaf::Invalid,
        } }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == query_reason(detail, kind)))]
pub(super) fn query_leaf(detail: Option<public::Detail>, kind: IncorrectKind) -> QueryLeaf {
    match detail {
        Some(public::INVALID_PREDICATE) => QueryLeaf::Predicate,
        _ if matches!(kind, IncorrectKind::RowPageUnbounded) => QueryLeaf::Unbounded,
        Some(public::INVALID_READ_WITNESS) => QueryLeaf::Witness,
        Some(public::ERASED_AGGREGATE_FIELD) => QueryLeaf::Aggregate,
        Some(public::PIN_CONFLICT) => QueryLeaf::Pin,
        Some(public::OUT_OF_WINDOW) => QueryLeaf::Window,
        _ => match kind {
            IncorrectKind::LimitExceeded(class) => QueryLeaf::Limit(class),
            _ => QueryLeaf::Invalid,
        },
    }
}

/// Only a database's own absence permits a reader to retire its state.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (missing is Database || (missing is NotFound && detail == Some(public::Detail::of_wire(76)))),
))]
pub(super) fn absent_database(missing: NotFoundKind, detail: Option<public::Detail>) -> bool {
    matches!((missing, detail), (NotFoundKind::Database, _) | (NotFoundKind::NotFound, Some(public::NO_HEAD)))
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Absence {
    Gone, Retired, Incomplete, Unavailable, Invalid,
}

/// Without a more specific leaf, an unavailable object says nothing about the database's lifetime.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if missing is Database || (missing is NotFound && detail == Some(public::Detail::of_wire(76))) { Absence::Gone }
        else if missing is NotRetained || detail == Some(public::Detail::of_wire(55)) { Absence::Retired }
        else if detail == Some(public::Detail::of_wire(56)) || detail == Some(public::Detail::of_wire(57)) { Absence::Incomplete }
        else if detail == Some(public::Detail::of_wire(17)) { Absence::Unavailable }
        else { Absence::Invalid },
))]
pub(super) fn absence(missing: NotFoundKind, detail: Option<public::Detail>) -> Absence {
    if absent_database(missing, detail) {
        return Absence::Gone;
    }
    match (missing, detail) {
        (NotFoundKind::NotRetained, _) | (_, Some(public::CUT_RETIRED)) => Absence::Retired,
        (_, Some(public::CUT_UNSEALABLE | public::INCOMPLETE_HISTORY)) => Absence::Incomplete,
        (_, Some(public::MISSING_OBJECT)) => Absence::Unavailable,
        _ => Absence::Invalid,
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Missing {
    Founder, Table, Expired, Incomplete, Retired, Gone,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if detail == Some(public::Detail::of_wire(184)) { Some(Missing::Founder) }
        else if detail == Some(public::Detail::of_wire(16)) { Some(Missing::Table) }
        else if missing is KeyExpired { Some(Missing::Expired) }
        else if detail == Some(public::Detail::of_wire(57)) { Some(Missing::Incomplete) }
        else if missing is NotRetained { Some(Missing::Retired) }
        else if missing is Database || (missing is NotFound && detail == Some(public::Detail::of_wire(76))) { Some(Missing::Gone) }
        else { None },
))]
pub(super) fn missing_leaf(missing: NotFoundKind, detail: Option<public::Detail>) -> Option<Missing> {
    match (missing, detail) {
        (_, Some(public::FOUNDER_UNDECLARED)) => Some(Missing::Founder),
        (_, Some(public::TABLE)) => Some(Missing::Table),
        (NotFoundKind::KeyExpired, _) => Some(Missing::Expired),
        (_, Some(public::INCOMPLETE_HISTORY)) => Some(Missing::Incomplete),
        (NotFoundKind::NotRetained, _) => Some(Missing::Retired),
        _ if absent_database(missing, detail) => Some(Missing::Gone),
        _ => None,
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum IncorrectLeaf {
    MemberIpv4, PublicationWrongDatabase, FounderAuthorityIntegrity, NotAFounder, Query(QueryLeaf),
}

/// Admission diagnostics take precedence over query-specific errors.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if detail == Some(public::Detail::of_wire(167)) { IncorrectLeaf::MemberIpv4 }
        else if detail == Some(public::Detail::of_wire(174)) { IncorrectLeaf::PublicationWrongDatabase }
        else if detail == Some(public::Detail::of_wire(185)) { IncorrectLeaf::FounderAuthorityIntegrity }
        else if detail == Some(public::Detail::of_wire(186)) { IncorrectLeaf::NotAFounder }
        else { IncorrectLeaf::Query(query_reason(detail, kind)) },
))]
pub(super) fn incorrect_step(detail: Option<public::Detail>, kind: IncorrectKind) -> IncorrectLeaf {
    match detail {
        Some(public::MEMBER_IPV4) => IncorrectLeaf::MemberIpv4,
        Some(public::PUBLICATION_WRONG_DATABASE) => IncorrectLeaf::PublicationWrongDatabase,
        Some(public::FOUNDER_AUTHORITY_INTEGRITY) => IncorrectLeaf::FounderAuthorityIntegrity,
        Some(public::NOT_A_FOUNDER) => IncorrectLeaf::NotAFounder,
        _ => IncorrectLeaf::Query(query_leaf(detail, kind)),
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ForbiddenLeaf {
    NoStableActor, ConfigurationDrift, GrantRootRotationNotAuthorized,
    ProtectedRowUnreadable, ConstraintAboveWriter, Unauthorized, Forbidden,
}

/// Only an authentication or permission failure without a more specific cause can report grant roots.
/// A claimed id is indistinguishable from an out-of-scope target.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Some(ForbiddenLeaf::NoStableActor) <==> detail == Some(public::Detail::of_wire(188)),
    out == Some(ForbiddenLeaf::ConfigurationDrift) <==> detail == Some(public::Detail::of_wire(189)),
    out == Some(ForbiddenLeaf::GrantRootRotationNotAuthorized) <==> detail == Some(public::Detail::of_wire(124)),
    out == Some(ForbiddenLeaf::ProtectedRowUnreadable) <==> detail == Some(public::Detail::of_wire(125)),
    out == Some(ForbiddenLeaf::ConstraintAboveWriter) <==> detail == Some(public::Detail::of_wire(130)),
    out == Some(ForbiddenLeaf::Unauthorized) <==> ((kind is PermissionDenied || kind is AuthenticationFailed)
        && (detail is None || detail == Some(public::Detail::of_wire(100)))),
    out == Some(ForbiddenLeaf::Forbidden) <==> (detail == Some(public::Detail::of_wire(58)) || detail == Some(public::Detail::of_wire(198))),
))]
pub(super) fn forbidden_leaf(kind: ForbiddenKind, detail: Option<public::Detail>) -> Option<ForbiddenLeaf> {
    Some(match detail {
        Some(public::NO_STABLE_ACTOR) => ForbiddenLeaf::NoStableActor,
        Some(public::CONFIGURATION_DRIFT) => ForbiddenLeaf::ConfigurationDrift,
        Some(public::GRANT_ROOT_ROTATION_NOT_AUTHORIZED) => ForbiddenLeaf::GrantRootRotationNotAuthorized,
        Some(public::PROTECTED_ROW_UNREADABLE) => ForbiddenLeaf::ProtectedRowUnreadable,
        Some(public::CONSTRAINT_ABOVE_WRITER) => ForbiddenLeaf::ConstraintAboveWriter,
        None if matches!(kind, ForbiddenKind::PermissionDenied | ForbiddenKind::AuthenticationFailed) =>
            ForbiddenLeaf::Unauthorized,
        Some(public::NOT_OWNER) if matches!(kind, ForbiddenKind::PermissionDenied | ForbiddenKind::AuthenticationFailed) =>
            ForbiddenLeaf::Unauthorized,
        Some(public::OUT_OF_SCOPE | public::ID_TAKEN) => ForbiddenLeaf::Forbidden,
        _ => return None,
    })
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ServiceLeaf {
    Withdrawn,
    UnrecordableDecision,
    KeyMissing,
    ReplicationDiffers,
    VectorUncalibrated,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Some(ServiceLeaf::Withdrawn) <==> *kind == Kind::Interrupted(InterruptedKind::Withdrawn),
    out == Some(ServiceLeaf::UnrecordableDecision) <==> *kind == Kind::Fault(FaultKind::UnrecordableDecision),
    out == Some(ServiceLeaf::KeyMissing) <==> *kind == Kind::Unavailable(UnavailableKind::KeyMissing),
    out == Some(ServiceLeaf::ReplicationDiffers) <==> *kind == Kind::Unavailable(UnavailableKind::ReplicationDiffers),
    out == Some(ServiceLeaf::VectorUncalibrated) <==> *kind == Kind::Unavailable(UnavailableKind::VectorUncalibrated),
))]
pub(super) fn service_leaf(kind: &Kind) -> Option<ServiceLeaf> {
    match kind {
        Kind::Interrupted(InterruptedKind::Withdrawn) => Some(ServiceLeaf::Withdrawn),
        Kind::Fault(FaultKind::UnrecordableDecision) => Some(ServiceLeaf::UnrecordableDecision),
        Kind::Unavailable(UnavailableKind::KeyMissing) => Some(ServiceLeaf::KeyMissing),
        Kind::Unavailable(UnavailableKind::ReplicationDiffers) => Some(ServiceLeaf::ReplicationDiffers),
        Kind::Unavailable(UnavailableKind::VectorUncalibrated) => Some(ServiceLeaf::VectorUncalibrated),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_credential_failures_can_name_a_grant_root() {
        for kind in [ForbiddenKind::AuthenticationFailed, ForbiddenKind::PermissionDenied] {
            assert!(matches!(forbidden_leaf(kind, None), Some(ForbiddenLeaf::Unauthorized)));
            assert!(matches!(forbidden_leaf(kind, Some(public::NOT_OWNER)), Some(ForbiddenLeaf::Unauthorized)));
            assert!(matches!(forbidden_leaf(kind, Some(public::ID_TAKEN)), Some(ForbiddenLeaf::Forbidden)));
            assert!(matches!(forbidden_leaf(kind, Some(public::OUT_OF_SCOPE)), Some(ForbiddenLeaf::Forbidden)));
            assert!(matches!(forbidden_leaf(kind, Some(public::NO_STABLE_ACTOR)), Some(ForbiddenLeaf::NoStableActor)));
        }
        assert!(forbidden_leaf(ForbiddenKind::NoMatchingRule, None).is_none());
        assert!(forbidden_leaf(ForbiddenKind::NoMatchingRule, Some(public::NOT_OWNER)).is_none());
    }

    #[test]
    fn specific_diagnostics_leave_other_requests_to_their_family() {
        let kind = IncorrectKind::RowPageUnbounded;
        assert!(matches!(incorrect_step(Some(public::NOT_A_FOUNDER), kind), IncorrectLeaf::NotAFounder));
        assert!(matches!(incorrect_step(Some(public::INVALID_PREDICATE), kind), IncorrectLeaf::Query(QueryLeaf::Predicate)));
        assert!(matches!(incorrect_step(Some(public::INVALID_READ_WITNESS), kind), IncorrectLeaf::Query(QueryLeaf::Unbounded)));
        assert!(matches!(incorrect_step(None, IncorrectKind::LimitExceeded(LimitKind::SeriesBytes)),
            IncorrectLeaf::Query(QueryLeaf::Limit(LimitKind::SeriesBytes))));
        assert!(matches!(service_leaf(&Kind::Unavailable(UnavailableKind::VectorUncalibrated)), Some(ServiceLeaf::VectorUncalibrated)));
        assert!(service_leaf(&Kind::Unavailable(UnavailableKind::Stopping)).is_none());
        assert!(service_leaf(&Kind::Busy(BusyKind::Busy)).is_none());
    }

    #[test]
    fn absence_keeps_database_retirement_and_storage_gaps_distinct() {
        use NotFoundKind::{Database, NotFound, NotRetained};
        assert!(matches!(absence(Database, Some(public::CUT_RETIRED)), Absence::Gone));
        assert!(matches!(absence(NotFound, Some(public::NO_HEAD)), Absence::Gone));
        assert!(matches!(absence(NotRetained, Some(public::INCOMPLETE_HISTORY)), Absence::Retired));
        assert!(matches!(absence(NotFound, Some(public::CUT_RETIRED)), Absence::Retired));
        assert!(matches!(absence(NotFound, Some(public::CUT_UNSEALABLE)), Absence::Incomplete));
        assert!(matches!(absence(NotFound, Some(public::INCOMPLETE_HISTORY)), Absence::Incomplete));
        assert!(matches!(absence(NotFound, Some(public::MISSING_OBJECT)), Absence::Unavailable));
        assert!(matches!(absence(NotFound, None), Absence::Invalid));
    }

    #[test]
    fn window_detail_precedes_a_limit_and_otherwise_preserves_its_class() {
        let kind = IncorrectKind::LimitExceeded(LimitKind::MemoryBudget);
        assert!(matches!(query_leaf(Some(public::OUT_OF_WINDOW), kind), QueryLeaf::Window));
        assert!(matches!(query_leaf(None, kind), QueryLeaf::Limit(LimitKind::MemoryBudget)));
        assert!(matches!(query_leaf(None, IncorrectKind::Invalid), QueryLeaf::Invalid));
    }

    #[test]
    fn public_details_and_family_facts_keep_their_precedence() {
        let conflict = Kind::Conflict(ConflictKind::RetryUnverifiable { position: 17 });
        assert!(matches!(non_busy_step(Some(41), &conflict), NonBusy::Early(41)));
        assert!(matches!(non_busy_step::<u8>(None, &conflict),
            NonBusy::Conflict(ConflictKind::RetryUnverifiable { position: 17 })));
        assert!(matches!(non_busy_step::<u8>(None, &Kind::NotFound(NotFoundKind::KeyExpired)),
            NonBusy::NotFound(NotFoundKind::KeyExpired)));
        assert_eq!(specific_step(Some(7), 3), 7);
        assert_eq!(specific_step(None, 3), 3);
        assert!(matches!(query_leaf(Some(public::INVALID_PREDICATE), IncorrectKind::RowPageUnbounded), QueryLeaf::Predicate));
        assert!(matches!(query_leaf(Some(public::INVALID_READ_WITNESS), IncorrectKind::RowPageUnbounded), QueryLeaf::Unbounded));
        assert!(matches!(missing_leaf(NotFoundKind::KeyExpired, Some(public::TABLE)), Some(Missing::Table)));
        assert!(matches!(missing_leaf(NotFoundKind::KeyExpired, Some(public::INCOMPLETE_HISTORY)), Some(Missing::Expired)));
        assert!(matches!(missing_leaf(NotFoundKind::NotFound, Some(public::NO_HEAD)), Some(Missing::Gone)));
        assert!(missing_leaf(NotFoundKind::NotFound, None).is_none());
    }
}
