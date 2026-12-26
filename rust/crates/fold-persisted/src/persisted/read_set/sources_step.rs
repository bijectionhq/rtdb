//! Row counts and source selection for a rebuild of one table.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn total(rows: int, more: int) -> int {
    if rows + more > u64::MAX { u64::MAX as int } else { rows + more }
}

pub open spec fn cached(last: Option<(usize, usize)>, address: usize) -> Option<usize> {
    match last {
        Some(pair) => if pair.0 == address { Some(pair.1) } else { None },
        None => None,
    }
}

pub open spec fn resolved(address: usize, slot: Option<usize>) -> Option<(usize, usize)> {
    match slot {
        Some(index) => Some((address, index)),
        None => None,
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == total(rows as int, more as int),
))]
pub(super) fn segment_total(rows: u64, more: u64) -> u64 {
    if more <= u64::MAX - rows { rows + more } else { u64::MAX }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if batch_table { count as u64 } else { 0u64 },
))]
pub(super) fn live_batches(batch_table: bool, count: usize) -> u64 {
    if batch_table { count as u64 } else { 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if rows < 0 { None } else { Some(rows as u64) },
))]
pub(super) fn nonnegative(rows: i64) -> Option<u64> {
    if rows < 0 { None } else { Some(rows as u64) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match metadata {
        Some(rows) => if rows >= 0 { Some(rows as u64) } else { None },
        None => None,
    },
))]
pub(super) fn recorded(metadata: Option<i64>) -> Option<u64> {
    match metadata {
        Some(rows) => nonnegative(rows),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (previous is None),
))]
pub(super) fn first_listing(previous: Option<usize>) -> bool {
    match previous {
        None => true,
        Some(_) => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == cached(last, address),
))]
pub(super) fn cached_file(last: Option<(usize, usize)>, address: usize) -> Option<usize> {
    match last {
        Some((file, place)) => if file == address { Some(place) } else { None },
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match file {
        None => Some(0usize),
        Some(address) => cached(last, address),
    },
))]
pub(super) fn known_place(last: Option<(usize, usize)>, file: Option<usize>) -> Option<usize> {
    match file {
        None => Some(0),
        Some(address) => cached_file(last, address),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == resolved(address, slot),
))]
pub(super) fn resolved_file(address: usize, slot: Option<usize>) -> Option<(usize, usize)> {
    match slot {
        Some(place) => Some((address, place)),
        None => None,
    }
}
