//! Typed Data refusal choices before protobuf encoding.

use rtdb_value::error::{BusyKind, Kind, LimitKind, NotFoundKind, Overload, RouteRefusal};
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
        LimitKind::PinRead | LimitKind::PinDurable | LimitKind::PinSystem | LimitKind::PinAccount if pins => Limit::Pins,
        LimitKind::RowCount if vector => Limit::Vector,
        LimitKind::MemoryBudget if page => Limit::Page,
        LimitKind::RowDeadlines => Limit::Deadlines,
        LimitKind::SeriesBytes => Limit::Series,
        LimitKind::PinRead | LimitKind::PinDurable | LimitKind::PinSystem | LimitKind::PinAccount
        | LimitKind::RowCount | LimitKind::MemoryBudget | LimitKind::Configuration | LimitKind::Program
        | LimitKind::MessageSize | LimitKind::RequestSize | LimitKind::QuerySpill | LimitKind::BatchSize
        | LimitKind::KeySize | LimitKind::RecordSize => Limit::Ordinary(class),
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Fallback {
    Busy(BusyKind),
    Conflict,
    Incorrect,
    Forbidden,
    NotFound(NotFoundKind),
    Gone,
    Unsupported,
    Unavailable,
    Cancelled,
    Internal,
}

/// A route that left the named pool needs resolution. Other route failures are unavailable.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Busy <==> (*kind) is Busy,
    *kind matches Kind::Busy(busy) ==> out == Fallback::Busy(busy),
    out is Conflict <==> (*kind) is Conflict,
    out is Incorrect <==> (*kind) is Incorrect,
    out is Forbidden <==> (*kind) is Forbidden,
    out is NotFound <==> (*kind) is NotFound,
    *kind matches Kind::NotFound(missing) ==> out == Fallback::NotFound(missing),
    out is Gone <==> (*kind).left(),
    out is Unsupported <==> (*kind) is Unsupported,
    out is Unavailable <==> ((*kind) is Unavailable || ((*kind) is Route && !(*kind).left())),
    out is Cancelled <==> (*kind) is Interrupted,
    out is Internal <==> (*kind) is Fault,
))]
pub(super) fn fallback(kind: &Kind) -> Fallback {
    match kind {
        Kind::Busy(busy) => Fallback::Busy(*busy),
        Kind::Conflict(_) => Fallback::Conflict,
        Kind::Incorrect(_) => Fallback::Incorrect,
        Kind::Forbidden(_) => Fallback::Forbidden,
        Kind::NotFound(missing) => Fallback::NotFound(*missing),
        Kind::Route(RouteRefusal::Gone | RouteRefusal::Moved { .. }) => Fallback::Gone,
        Kind::Unsupported(_) => Fallback::Unsupported,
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
