//! Page boundaries and the inclusive intersection of a single leaf range.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn stop<T>(count: usize, first: Option<T>) -> Option<T> {
    if count == 0 { None } else { first }
}

pub open spec fn upper(end: u64, limit: u64) -> u64 { if end < limit { end } else { limit } }

pub open spec fn clipped(lo: u64, hi: u64, limit: u64) -> Option<(u64, u64)> {
    if lo <= upper(hi, limit) { Some((lo, upper(hi, limit))) } else { None }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> count > 0,
))]
pub(crate) fn has_work(count: usize) -> bool {
    count != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == stop(count, first),
))]
pub(crate) fn boundary<T>(count: usize, first: Option<T>) -> Option<T> {
    if has_work(count) { first } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == stop(count, first),
))]
pub(crate) fn run_end<T>(count: usize, first: Option<(T, T)>) -> Option<(T, T)> {
    boundary(count, first)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> count == 1,
))]
pub(crate) fn single(count: usize) -> bool {
    count == 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (lo <= hi && hi <= limit),
))]
pub(crate) fn fully_covered(lo: u64, hi: u64, limit: u64) -> bool {
    lo <= hi && hi <= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == upper(hi, limit),
))]
pub(crate) fn last_leaf(hi: u64, limit: u64) -> u64 {
    if hi < limit { hi } else { limit }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> lo <= hi,
))]
pub(crate) fn nonempty(lo: u64, hi: u64) -> bool {
    lo <= hi
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == clipped(lo, hi, limit),
))]
pub(crate) fn intersection(lo: u64, hi: u64, limit: u64) -> Option<(u64, u64)> {
    let last = last_leaf(hi, limit);
    if nonempty(lo, last) { Some((lo, last)) } else { None }
}
