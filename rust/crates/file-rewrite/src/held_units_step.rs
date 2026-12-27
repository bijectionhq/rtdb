//! Fold missed units into a bounded sample and count each affected row once.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn sampled(count: usize, limit: usize) -> bool { count < limit }

pub open spec fn destination(closes: bool, count: usize, limit: usize) -> Option<bool> {
    if closes { Some(true) } else if sampled(count, limit) { Some(false) } else { None }
}

pub open spec fn affected(previous: bool, missing: bool) -> bool { previous || missing }

pub open spec fn counted(rows: u64, missed: bool) -> int {
    if missed { rows + 1 } else { rows as int }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !empty,
))]
pub(crate) fn has_evidence(empty: bool) -> bool {
    !empty
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> sampled(count, limit),
))]
pub(crate) fn sample_open(count: usize, limit: usize) -> bool {
    count < limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == destination(closes, count, limit),
))]
pub(crate) fn keep_closed(closes: bool, count: usize, limit: usize) -> Option<bool> {
    if closes { Some(true) }
    else if sample_open(count, limit) { Some(false) }
    else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> affected(previous, missing),
))]
pub(crate) fn row_missed(previous: bool, missing: bool) -> bool {
    previous || missing
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if missed { 1u64 } else { 0u64 },
))]
pub(crate) fn row_charge(missed: bool) -> u64 {
    if missed { 1 } else { 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires counted(rows, missed) <= u64::MAX,
    ensures out == counted(rows, missed),
))]
pub(crate) fn finish_row(rows: u64, missed: bool) -> u64 {
    rows + row_charge(missed)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match answer { Ok(units) => Some(units), Err(_) => None },
))]
pub(crate) fn readable_units<T, E>(answer: Result<T, E>) -> Option<T> {
    match answer { Ok(units) => Some(units), Err(_) => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (rows > 0),
))]
pub(crate) fn has_misses(rows: u64) -> bool {
    rows != 0
}
