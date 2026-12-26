//! What the period scalars answer for their operands, before any instant is placed or any period is built.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What an operand holds.
#[derive(Clone, Copy)]
pub(super) enum Held {
    Null,
    Period,
    Instant,
    Other,
}

/// What a call answers for its operands.
#[derive(Clone, Copy)]
pub(super) enum Answer {
    /// What the periods say.
    Evaluated,
    Null,
    Refused,
}

/// What a call of `contains` answers for its operands.
#[derive(Clone, Copy)]
pub(super) enum Containment {
    Null,
    OfPeriod,
    OfInstant,
    /// The first operand is no period.
    OuterRefused,
    /// The second operand is neither a period nor an instant.
    InnerRefused,
}

/// Where the microsecond of an endpoint comes from.
#[derive(Clone, Copy)]
pub(super) enum Placed {
    /// The start of a day in the session zone.
    Day,
    /// The instant itself.
    Zoned,
    /// A local time in the session zone.
    Local,
    Refused,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A null operand is null before the kind of any operand counts.
pub(super) open spec fn answered(left: Held, right: Held) -> Answer {
    if left is Null || right is Null { Answer::Null }
    else if left is Period && right is Period { Answer::Evaluated }
    else { Answer::Refused }
}

/// The end of a period that has no bound there stands at the last number of its side.
pub(super) open spec fn bounded(at: i64, open: i64) -> Option<i64> {
    if at == open { None } else { Some(at) }
}

}

/// Whether a call has just the operands that it takes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> arguments == wanted))]
pub(super) fn takes(arguments: usize, wanted: usize) -> bool {
    arguments == wanted
}

/// What a call answers for its one operand.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == answered(held, held)))]
pub(super) fn one_answer(held: Held) -> Answer {
    match held {
        Held::Null => Answer::Null,
        Held::Period => Answer::Evaluated,
        Held::Instant | Held::Other => Answer::Refused,
    }
}

/// What a call answers for its two operands.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == answered(left, right)))]
pub(super) fn pair_answer(left: Held, right: Held) -> Answer {
    match (left, right) {
        (Held::Null, _) | (_, Held::Null) => Answer::Null,
        (Held::Period, Held::Period) => Answer::Evaluated,
        _ => Answer::Refused,
    }
}

/// What `contains` answers for a period and what may lie in it. The first operand is refused before the second.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Null <==> outer is Null || inner is Null,
        out is OfPeriod <==> outer is Period && inner is Period,
        out is OfInstant <==> outer is Period && inner is Instant,
        out is InnerRefused <==> outer is Period && inner is Other,
))]
pub(super) fn containment(outer: Held, inner: Held) -> Containment {
    match (outer, inner) {
        (Held::Null, _) | (_, Held::Null) => Containment::Null,
        (Held::Period, Held::Period) => Containment::OfPeriod,
        (Held::Period, Held::Instant) => Containment::OfInstant,
        (Held::Period, Held::Other) => Containment::InnerRefused,
        (Held::Instant | Held::Other, _) => Containment::OuterRefused,
    }
}

/// Where the microsecond of an endpoint comes from. `zoned` is whether a timestamp has a zone, and none for no timestamp.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Day <==> day,
        out is Zoned <==> !day && zoned == Some(true),
        out is Local <==> !day && zoned == Some(false),
))]
pub(super) fn placed(day: bool, zoned: Option<bool>) -> Placed {
    if day {
        return Placed::Day;
    }
    match zoned {
        Some(true) => Placed::Zoned,
        Some(false) => Placed::Local,
        None => Placed::Refused,
    }
}

/// The start of a period, or none where it has no start.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == bounded(lower, i64::MIN)))]
pub(super) fn start_of(lower: i64) -> Option<i64> {
    if lower == i64::MIN { None } else { Some(lower) }
}

/// The end of a period, or none where it has no end.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == bounded(upper, i64::MAX)))]
pub(super) fn end_of(upper: i64) -> Option<i64> {
    if upper == i64::MAX { None } else { Some(upper) }
}

/// Whether a period has no start.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> bounded(lower, i64::MIN) is None))]
pub(super) fn starts_open(lower: i64) -> bool {
    lower == i64::MIN
}

/// Whether a period has no end.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> bounded(upper, i64::MAX) is None))]
pub(super) fn ends_open(upper: i64) -> bool {
    upper == i64::MAX
}

/// Whether the bound of an operand is of the operand's own type, which it is where the operand is nothing or null.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> nothing || null))]
pub(super) fn bound_passes(nothing: bool, null: bool) -> bool {
    nothing || null
}
