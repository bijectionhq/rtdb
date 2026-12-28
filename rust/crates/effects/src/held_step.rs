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
