//! The numbers that the lease rules read from a host's clock: which way each span rounds, and what a span or a count that
//! no number holds stands for.
//!
//! A lease and a notice round down, so neither is ever longer than it was given. What is held against them stands for the
//! longest time there is where no number holds it.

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

/// The value, or the greatest one where the range does not hold it.
pub open spec fn at_most_range(value: int) -> int {
    if value <= u64::MAX { value } else { u64::MAX as int }
}

/// The value, or the greatest one where there is none.
pub open spec fn or_longest(value: Option<u64>) -> u64 {
    if value is Some { value->0 } else { u64::MAX }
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

/// `duration` in whole microseconds, rounded down. One that the range does not hold is the longest that it does.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == at_most_range(span(duration) / 1_000)))]
pub(super) fn micros_down(duration: (u64, u32)) -> u64 {
    let micros = duration.0 as u128 * 1_000_000 + duration.1 as u128 / 1_000;
    if micros > u64::MAX as u128 { u64::MAX } else { micros as u64 }
}

/// A time already rounded up. One that the range did not hold is the longest that it does.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == or_longest(micros)))]
pub(super) fn or_most(micros: Option<u64>) -> u64 {
    match micros {
        Some(micros) => micros,
        None => u64::MAX,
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

/// The microseconds that a holder's lease is judged by: the time since its claim, the lease and the skew budget. The first
/// and the last come rounded up, and the lease is never longer than it was given.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 == or_longest(elapsed_up),
        out.1 * 1_000 <= span(lease),
        out.1 == at_most_range(span(lease) / 1_000),
        out.2 == or_longest(skew_up),
))]
pub(super) fn holder_terms(elapsed_up: Option<u64>, lease: (u64, u32), skew_up: Option<u64>) -> (u64, u64, u64) {
    (or_most(elapsed_up), micros_down(lease), or_most(skew_up))
}

/// The microseconds that a renewal notice is judged by: the notice, never longer than it was given, and the time that a
/// renewal needs, which comes rounded up.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 * 1_000 <= span(notice),
        out.0 == at_most_range(span(notice) / 1_000),
        out.1 == or_longest(budget_up),
))]
pub(super) fn notice_terms(notice: (u64, u32), budget_up: Option<u64>) -> (u64, u64) {
    (micros_down(notice), or_most(budget_up))
}

/// Whether a renewal that starts at its notice ends in time: more is left than both readings can be off and the renewal
/// needs.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (notice > max_behind_us + max_ahead_us + budget)))]
pub(super) fn notice_suffices(notice: u64, max_behind_us: u64, max_ahead_us: u64, budget: u64) -> bool {
    notice as u128 > max_behind_us as u128 + max_ahead_us as u128 + budget as u128
}
