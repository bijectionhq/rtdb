//! The numbers that the lease rules read from a host's clock: which way each span rounds, and what a span that no number
//! holds stands for.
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
