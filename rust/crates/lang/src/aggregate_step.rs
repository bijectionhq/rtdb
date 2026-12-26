//! Aggregate input families, clock accumulation and output selection.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn avg(empty: bool, numeric: bool, duration: bool) -> Average {
    if duration { Average::Duration }
    else if numeric || empty { Average::Float }
    else { Average::Reject }
}

pub open spec fn ordered(numeric: bool, temporal: bool, lexical: bool) -> bool {
    lexical || numeric || temporal
}

pub open spec fn comparable(empty: bool, scalar: bool) -> bool { empty || scalar }

pub open spec fn observed(a: (bool, bool, bool), b: (bool, bool, bool)) -> (bool, bool, bool) {
    (a.0 || b.0, a.1 || b.1, a.2 || b.2)
}
}

#[derive(Clone, Copy)]
pub enum Average { Float, Duration, Reject }

#[derive(Clone, Copy)]
pub enum Extremum { Keep, Incomparable, Unsupported }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (nothing || null),
))]
pub(crate) fn no_values(nothing: bool, null: bool) -> bool {
    nothing || null
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (null || boolean),
))]
pub(crate) fn boolean_leg(null: bool, boolean: bool) -> bool {
    null || boolean
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == avg(empty, numeric, duration),
))]
pub(crate) fn average(empty: bool, numeric: bool, duration: bool) -> Average {
    if duration { Average::Duration }
    else if empty || numeric { Average::Float }
    else { Average::Reject }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (day, zone == Some(false), zone == Some(true)),
))]
pub(crate) fn clock_leg(day: bool, zone: Option<bool>) -> (bool, bool, bool) {
    match zone {
        Some(zoned) => (day, !zoned, zoned),
        None => (day, false, false),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == observed(seen, leg),
))]
pub(crate) fn observe(seen: (bool, bool, bool), leg: (bool, bool, bool)) -> (bool, bool, bool) {
    (seen.0 || leg.0, seen.1 || leg.1, seen.2 || leg.2)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> ordered(numeric, temporal, lexical),
))]
pub(crate) fn ordered_scalar(numeric: bool, temporal: bool, lexical: bool) -> bool {
    numeric || temporal || lexical
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> comparable(empty, scalar),
))]
pub(crate) fn ordered_input(empty: bool, scalar: bool) -> bool {
    empty || scalar
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if mixed { Extremum::Incomparable }
        else if supported { Extremum::Keep } else { Extremum::Unsupported },
))]
pub(crate) fn extremum(mixed: bool, supported: bool) -> Extremum {
    if mixed { Extremum::Incomparable }
    else if supported { Extremum::Keep }
    else { Extremum::Unsupported }
}
