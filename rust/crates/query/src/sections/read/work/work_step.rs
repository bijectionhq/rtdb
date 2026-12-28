//! How work across the parts of a read is joined.
//!
//! `verification/verus/w18_c06_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// A total that stays at the last number instead of wrapping.
pub(super) open spec fn at_most_all(total: int) -> int { if total <= u64::MAX { total } else { u64::MAX as int } }
}

/// A counter with `more` added.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == at_most_all(total + more)))]
pub(super) fn added(total: u64, more: u64) -> u64 {
    if more <= u64::MAX - total { total + more } else { u64::MAX }
}

/// A duration as a counter of nanoseconds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == at_most_all(nanos as int)))]
pub(super) fn counted_nanos(nanos: u128) -> u64 {
    if nanos <= u64::MAX as u128 { nanos as u64 } else { u64::MAX }
}

/// The index entries behind `rows` examined rows: one for each where an index served them, else none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if indexed { rows } else { 0 }))]
fn entries_of(rows: u64, indexed: bool) -> u64 {
    if indexed { rows } else { 0 }
}

/// Only an ordered index seek keeps its speculative estimate.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (ordered && choice is Some),
    out is Some ==> out == choice,
))]
pub(super) fn retained_choice<T>(ordered: bool, choice: Option<T>) -> Option<T> {
    if ordered { choice } else { None }
}

/// Both counters saturate independently, and index work stays a subset of row work.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == at_most_all(examined + rows),
    out.1 == if indexed { at_most_all(entries + rows) } else { entries as int },
    entries <= examined ==> out.1 <= out.0,
))]
pub(super) fn examined_totals(examined: u64, entries: u64, rows: u64, indexed: bool) -> (u64, u64) {
    (added(examined, rows), added(entries, entries_of(rows, indexed)))
}

/// The first part is the left page. Every later part is one right probe, even an empty one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        part == 0 ==> out == (rows, right, probes),
        part != 0 ==> out.0 == left && out.1 == at_most_all(right + rows) && out.2 == at_most_all(probes + 1),
))]
pub(super) fn join_rows(part: usize, left: u64, right: u64, probes: u64, rows: u64) -> (u64, u64, u64) {
    if part == 0 { (rows, right, probes) } else { (left, added(right, rows), added(probes, 1)) }
}

/// The first value that a part named.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if held is Some { held } else { next }))]
pub(super) fn first_named<T>(held: Option<T>, next: Option<T>) -> Option<T> {
    match held {
        Some(first) => Some(first),
        None => next,
    }
}

/// Whether the parts disagree on why they were exact. `same` says whether a reason equals the one before it, if there was one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (disagree || same == Some(false))))]
pub(super) fn disagree_after(disagree: bool, same: Option<bool>) -> bool {
    match same {
        Some(equal) => disagree || !equal,
        None => disagree,
    }
}

/// Whether a reason for an exact answer stands: the answer is exact, and its parts name one reason.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> exact && !disagree))]
pub(super) fn reason_stands(exact: bool, disagree: bool) -> bool {
    exact && !disagree
}
