//! How the work and the erasure evidence of the parts of a read are joined.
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

/// The later of two stamps. Any stamp is later than none.
pub(super) open spec fn later_stamp(one: Option<u64>, other: Option<u64>) -> Option<u64> {
    match (one, other) {
        (Some(a), Some(b)) => if a >= b { Some(a) } else { Some(b) },
        (Some(a), None) => Some(a),
        (None, held) => held,
    }
}

}

/// The cover after one more stamp, which never falls.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == later_stamp(cover, stamp)))]
pub(super) fn raised(cover: Option<u64>, stamp: Option<u64>) -> Option<u64> {
    match (cover, stamp) {
        (Some(held), Some(new)) => if held >= new { Some(held) } else { Some(new) },
        (Some(held), None) => Some(held),
        (None, new) => new,
    }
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
pub(super) fn entries_of(rows: u64, indexed: bool) -> u64 {
    if indexed { rows } else { 0 }
}

/// The left and the right rows of a join after a part with `rows`. The first part is the left page, each later one a right read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        part == 0 ==> out.0 == rows && out.1 == right,
        part != 0 ==> out.0 == left && out.1 == at_most_all(right + rows),
))]
pub(super) fn join_rows(part: usize, left: u64, right: u64, rows: u64) -> (u64, u64) {
    if part == 0 { (rows, right) } else { (left, added(right, rows)) }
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
