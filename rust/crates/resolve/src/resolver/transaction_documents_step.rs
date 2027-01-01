//! Document scratch charges, field selection and half-open interval comparisons.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn envelope(lower: i64, upper: i64, start: i64, end: i64) -> (i64, i64) {
    (if start < lower { start } else { lower }, if end > upper { end } else { upper })
}

pub open spec fn crosses(end: Option<i64>, start: i64) -> bool {
    end matches Some(stop) && stop > start
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if headers + columns + 4096 <= usize::MAX {
        Some((headers + columns + 4096) as usize)
    } else { None },
))]
pub(crate) fn scratch_bytes(headers: usize, columns: usize) -> Option<usize> {
    match headers.checked_add(columns) {
        Some(total) => total.checked_add(4096),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if rows * 96 <= usize::MAX { Some((rows * 96) as usize) } else { None },
))]
pub(crate) fn interval_bytes(rows: usize) -> Option<usize> {
    rows.checked_mul(96)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (named && !null),
))]
pub(crate) fn endpoint(named: bool, null: bool) -> bool {
    named && !null
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match given { Some(at) => at, None => fallback },
))]
pub(crate) fn default_time(given: Option<i64>, fallback: i64) -> i64 {
    match given { Some(at) => at, None => fallback }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(from || to),
))]
pub(crate) fn content_field(from: bool, to: bool) -> bool {
    !from && !to
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (rows > 1),
))]
pub(crate) fn try_batch(rows: usize) -> bool {
    rows > 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == envelope(lower, upper, start, end),
))]
pub(crate) fn extend(lower: i64, upper: i64, start: i64, end: i64) -> (i64, i64) {
    (if lower <= start { lower } else { start }, if upper >= end { upper } else { end })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> crosses(end, start),
))]
pub(crate) fn overlaps(end: Option<i64>, start: i64) -> bool {
    match end { Some(stop) => stop > start, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (rows != 0),
))]
pub(crate) fn has_conflict(rows: usize) -> bool {
    rows != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (reserved && !permitted),
))]
pub(crate) fn forbidden(reserved: bool, permitted: bool) -> bool {
    reserved && !permitted
}

/// Replay in row order if two incoming intervals conflict.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if overlap { None } else { Some(envelope(lower, upper, start, end)) },
))]
pub(crate) fn include_interval(overlap: bool, lower: i64, upper: i64, start: i64, end: i64) -> Option<(i64, i64)> {
    if overlap { None } else { Some(extend(lower, upper, start, end)) }
}

/// The partition excludes a same-IID interval starting exactly at the probe's upper bound.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (order == Ordering::Less || (order == Ordering::Equal && start < upper)),
))]
pub(crate) fn before_probe_end(order: Ordering, start: i64, upper: i64) -> bool {
    match order {
        Ordering::Less => true,
        Ordering::Equal => start < upper,
        Ordering::Greater => false,
    }
}
