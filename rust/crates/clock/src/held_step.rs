//! The numbers that a holder reads from a host's clock for how long it has held something, and what a count that no number
//! holds stands for: the longest time there is.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A span of whole seconds and further nanoseconds, in nanoseconds.
pub open spec fn span(duration: (u64, u32)) -> int {
    duration.0 as int * 1_000_000_000 + duration.1 as int
}

pub open spec fn larger(a: int, b: int) -> int {
    if a >= b { a } else { b }
}

}

/// `duration` in nanoseconds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == span(duration)))]
pub(super) fn nanoseconds(duration: (u64, u32)) -> u128 {
    duration.0 as u128 * 1_000_000_000 + duration.1 as u128
}

/// A count of a clock in nanoseconds. A host without the count has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> counted is Some,
        counted is Some ==> out->0 == span(counted->0),
))]
pub(super) fn count_nanoseconds(counted: Option<(u64, u32)>) -> Option<u128> {
    match counted {
        Some(counted) => Some(nanoseconds(counted)),
        None => None,
    }
}

/// How long a holder has held something, where a number of nanoseconds holds it. None is the longest time there is.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> held <= u64::MAX,
        out is Some ==> out->0 == held,
))]
pub(super) fn held_nanoseconds(held: u128) -> Option<u64> {
    if held > u64::MAX as u128 { None } else { Some(held as u64) }
}

/// How long a holder has held something, in nanoseconds: the time between two counts of a clock that runs through a
/// suspend, or `ticks` where that is longer. A missing or reversed count bounds nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some) == (from is Some && now is Some && from->0 <= now->0
            && larger(now->0 - from->0, ticks as int) <= u64::MAX),
        out is Some ==> out->0 == larger(now->0 - from->0, ticks as int),
))]
pub(super) fn held_span(ticks: u128, from: Option<u128>, now: Option<u128>) -> Option<u64> {
    match (from, now) {
        (Some(from), Some(now)) if from <= now => {
            let counted = now - from;
            held_nanoseconds(if counted >= ticks { counted } else { ticks })
        }
        _ => None,
    }
}

/// Compose the three clock readings before converting the result back to a host duration.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some) == (from is Some && now is Some && span(from->0) <= span(now->0)
            && larger(span(now->0) - span(from->0), span(ticks)) <= u64::MAX),
        out is Some ==> out->0 == larger(span(now->0) - span(from->0), span(ticks)),
))]
pub(super) fn elapsed_nanos(
    ticks: (u64, u32),
    from: Option<(u64, u32)>,
    now: Option<(u64, u32)>,
) -> Option<u64> {
    held_span(nanoseconds(ticks), count_nanoseconds(from), count_nanoseconds(now))
}

/// Only time beyond the scheduling ticks shortens the original window.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires window <= u64::MAX as int * 1_000_000_000 + 999_999_999,
    ensures
        span(out) == larger(window as int - larger(held as int - ticks as int, 0), 0),
        out.1 < 1_000_000_000,
))]
pub(super) fn awake_window(window: u128, held: u128, ticks: u128) -> (u64, u32) {
    let suspended = if held > ticks { held - ticks } else { 0 };
    let remaining = if window > suspended { window - suspended } else { 0 };
    duration_parts(remaining)
}

/// Split the adjusted window without narrowing its total nanoseconds to u64.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires nanos <= u64::MAX as int * 1_000_000_000 + 999_999_999,
    ensures span(out) == nanos, out.1 < 1_000_000_000,
))]
fn duration_parts(nanos: u128) -> (u64, u32) {
    ((nanos / 1_000_000_000) as u64, (nanos % 1_000_000_000) as u32)
}

/// A lost, reversed or unrepresentable count consumes the longest host duration.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        elapsed is Some ==> span(out) == elapsed->0,
        elapsed is None ==> out == (u64::MAX, 999_999_999u32),
        out.1 < 1_000_000_000,
))]
pub(super) fn elapsed_parts(elapsed: Option<u64>) -> (u64, u32) {
    match elapsed {
        Some(nanos) => duration_parts(nanos as u128),
        None => (u64::MAX, 999_999_999),
    }
}
