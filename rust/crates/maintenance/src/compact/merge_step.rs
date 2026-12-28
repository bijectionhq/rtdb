//! Compose event classification with the per-entity cohort and polygon decisions.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::time::EventOp;
use super::{cohort_step as cohort, resolution_step as resolution, visit_step as visit};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn exceptional(op: EventOp, empty: bool, at: i64) -> bool {
    op is Erase || empty || at == i64::MAX
}

pub(crate) open spec fn restart(held: resolution::Cohort, at: i64) -> bool {
    !held.erased && held.time != Some(at)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> op is Erase,
))]
pub(crate) fn erases(op: EventOp) -> bool {
    match op {
        EventOp::Erase => true,
        EventOp::Put | EventOp::Delete | EventOp::Redacted => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> op is Redacted,
))]
pub(crate) fn redacted(op: EventOp) -> bool {
    match op {
        EventOp::Redacted => true,
        EventOp::Put | EventOp::Delete | EventOp::Erase => false,
    }
}

/// Only a nonempty, strictly ordered page needs individual inspection.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if !ordered { Some(true) } else if length == 0 { Some(false) } else { None },
))]
pub(crate) fn scan_without_visiting(ordered: bool, length: usize) -> Option<bool> {
    if resolution::inspect_exceptions(ordered, length) { None }
    else { Some(cohort::needs_scan(ordered, false)) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> exceptional(op, empty, at),
))]
pub(crate) fn needs_resolution(op: EventOp, empty: bool, at: i64) -> bool {
    cohort::exceptional(erases(op), empty, visit::at_last_time(at))
}

/// The calculator starts a new time only until the first erase.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.1 == restart(held, at),
        out.0.time == if held.erased { held.time } else { Some(at) },
        out.0.erased == (held.erased || erase),
))]
pub(crate) fn next_cohort(held: resolution::Cohort, at: i64, erase: bool) -> (resolution::Cohort, bool) {
    let changed = cohort::reset_time(held.time, at);
    resolution::advance(held, at, changed, erase)
}

/// Dispatch on the old state so that an erase never hides itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == cohort::route(held.erased, op is Erase),
        out.1.time == if held.erased { held.time } else { Some(at) },
        out.1.erased == (held.erased || op is Erase),
        out.2 == restart(held, at),
))]
pub(crate) fn transition(held: resolution::Cohort, op: EventOp, at: i64) -> (cohort::Action, resolution::Cohort, bool) {
    let erase = erases(op);
    let (next, reset) = next_cohort(held, at, erase);
    (cohort::action(held.erased, erase), next, reset)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (true, false, 0u64),
))]
pub(crate) fn hidden() -> (bool, bool, u64) {
    resolution::same_time(true, false, 0)
}

/// A resolved row contributes either one whole row or its surviving pieces.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (false, whole, if whole { 0u64 } else { staying }),
))]
pub(crate) fn resolved(whole: bool, staying: u64) -> (bool, bool, u64) {
    resolution::same_time(false, whole, staying)
}
