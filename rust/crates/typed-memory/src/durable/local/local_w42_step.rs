//! Ordinals, replay evidence and delivery failures of a local journal.
//!
//! Mounted by `verification/verus/w42_a02_steps`.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A reported submission failure keeps its own evidence.
/// An unclassified error can withhold a decision only when this turn installed a tip.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Failure<F, T, E> {
    Reported(F),
    Withheld(T, E),
    Storage(E),
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn spans(start: u64, count: u64, through: u64) -> bool {
    start + count == through
}

pub(super) open spec fn position(start: u64, index: u64) -> int {
    start as int + index as int + 1
}

pub(super) open spec fn held_at(same_tip: bool, observed: u64, wanted: u64) -> bool {
    observed == wanted && same_tip
}

pub(super) open spec fn failed<F, T, E>(cause: Result<F, E>, held: Option<T>) -> Failure<F, T, E> {
    match cause {
        Ok(failure) => Failure::Reported(failure),
        Err(error) => match held {
            Some(tip) => Failure::Withheld(tip, error),
            None => Failure::Storage(error),
        },
    }
}

}

/// Subtraction also rejects a batch that would wrap past the last ordinal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == spans(start, count, through)))]
pub(super) fn ends_at(start: u64, count: u64, through: u64) -> bool {
    through >= start && through - start == count
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires start + index < u64::MAX,
    ensures out == position(start, index),
))]
pub(super) fn ordinal(start: u64, index: u64) -> u64 {
    start + index + 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == held_at(same_tip, observed, wanted)))]
pub(super) fn holds(same_tip: bool, observed: u64, wanted: u64) -> bool {
    same_tip && observed == wanted
}

/// The writer itself owns one reference for its whole lifetime.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> owners >= 2))]
pub(super) fn answering(owners: usize) -> bool {
    owners > 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> limit > maximum))]
pub(super) fn image_fits(limit: usize, maximum: usize) -> bool {
    limit <= maximum
}

/// The signed frame must bind both ends of the step as well as its kind.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!kind || !prior || !next)))]
pub(super) fn bound_frame(kind: bool, prior: bool, next: bool) -> bool {
    kind && prior && next
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == failed(cause, held)))]
pub(super) fn classify<F, T, E>(cause: Result<F, E>, held: Option<T>) -> Failure<F, T, E> {
    match (cause, held) {
        (Ok(failure), _) => Failure::Reported(failure),
        (Err(error), Some(tip)) => Failure::Withheld(tip, error),
        (Err(error), None) => Failure::Storage(error),
    }
}
