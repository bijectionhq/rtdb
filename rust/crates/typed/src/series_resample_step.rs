//! Grid and sample admission, reading provenance and exact interpolation distances.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn left(at: i64, sample: i64) -> Option<i64> {
    if at < sample { None } else { Some(sample) }
}

pub open spec fn right(at: i64, sample: i64) -> Option<i64> {
    if at > sample { None } else { Some(sample) }
}

pub open spec fn distance(start: i64, end: i64) -> int {
    end - start
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> gap > 0,
))]
pub(crate) fn valid_gap(gap: i64) -> bool {
    gap > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (at < i64::MAX && advances),
))]
pub(crate) fn accepts(at: i64, advances: bool) -> bool {
    advances && at != i64::MAX
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == left(at, sample),
))]
pub(crate) fn before(at: i64, sample: i64) -> Option<i64> {
    if sample <= at { Some(sample) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == right(at, sample),
))]
pub(crate) fn after(at: i64, sample: i64) -> Option<i64> {
    if sample >= at { Some(sample) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (first_finite && last_finite),
))]
pub(crate) fn can_interpolate(first_finite: bool, last_finite: bool) -> bool {
    first_finite && last_finite
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == distance(start, end),
))]
pub(crate) fn difference(start: i64, end: i64) -> i128 {
    end as i128 - start as i128
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == distance(start, at), out.1 == distance(start, end),
        start < at < end ==> 0 < out.0 < out.1,
))]
pub(crate) fn fraction(at: i64, start: i64, end: i64) -> (i128, i128) {
    (difference(start, at), difference(start, end))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires count * 8 <= usize::MAX,
    ensures out == count * 8,
))]
pub(crate) fn grid_payload(count: usize) -> usize {
    count * 8
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires header + payload <= usize::MAX, header + payload <= u64::MAX,
    ensures out == header + payload,
))]
pub(crate) fn held_bytes(header: usize, payload: usize) -> u64 {
    (header + payload) as u64
}
