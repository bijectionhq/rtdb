//! Bounds for interleaved ranges, offsets, buffers and masked union legs.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn fits(end: usize, length: usize) -> bool {
    end <= length
}

pub open spec fn gap(start: usize, end: usize) -> int {
    if start < end { end - start } else { 0 }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> fits(end, length),
))]
pub(crate) fn slice_fits(end: usize, length: usize) -> bool {
    end <= length
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == gap(start, end),
))]
pub(crate) fn null_gap(start: usize, end: usize) -> usize {
    end.saturating_sub(start)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (null_type && nullable),
))]
pub(crate) fn null_leg(null_type: bool, nullable: bool) -> bool {
    null_type && nullable
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out { Some(n) => n as int == count * width, None => count * width > usize::MAX },
))]
pub(crate) fn fixed_extent(count: usize, width: usize) -> Option<usize> {
    count.checked_mul(width)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out { Some(n) => n as int == start + length, None => start + length > usize::MAX },
))]
pub(crate) fn range_end(start: usize, length: usize) -> Option<usize> {
    start.checked_add(length)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (named == leg),
))]
pub(crate) fn sparse_pick(named: i8, leg: i8) -> bool {
    named == leg
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out { Some(n) => n as int == rows + 1, None => rows == usize::MAX },
))]
pub(crate) fn offset_count(rows: usize) -> Option<usize> {
    rows.checked_add(1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out { Some(n) => start + n == end, None => end < start },
))]
pub(crate) fn byte_span(start: usize, end: usize) -> Option<usize> {
    end.checked_sub(start)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out >= 64 && out >= native && (out == 64 || out == native),
))]
pub(crate) fn alignment(native: usize) -> usize {
    if native < 64 { 64 } else { native }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (nulls == 0),
))]
pub(crate) fn map_keys_valid(nulls: usize) -> bool {
    nulls == 0
}

/// A flat copy can retain an input buffer only for a complete run.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (start == 0 && end == length),
))]
pub(crate) fn whole_run(start: usize, end: usize, length: usize) -> bool {
    start == 0 && end == length
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (start <= end && end <= len),
))]
pub(crate) fn span_held(start: usize, end: usize, len: usize) -> bool {
    start <= end && end <= len
}

#[test]
fn validity_spans_must_be_ordered_and_bounded() {
    assert!(span_held(2, 2, 2));
    assert!(!span_held(2, 1, 2));
    assert!(!span_held(1, 3, 2));
}
