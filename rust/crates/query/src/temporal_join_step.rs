//! Sorted interval validation and temporal merge cursor decisions.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn expired(end: Option<i64>, t: i64) -> bool {
    match end { Some(stop) => stop <= t, None => false }
}

pub open spec fn consumed(time: i64, instant: i64, forward: bool) -> bool {
    time < instant || (!forward && time == instant)
}

pub open spec fn closest(left: (usize, u64), right: (usize, u64)) -> usize {
    if left.1 <= right.1 { left.0 } else { right.0 }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (rows <= u32::MAX as usize),
))]
pub(crate) fn indexable(rows: usize) -> bool {
    rows <= u32::MAX as usize
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (nulls == 0),
))]
pub(crate) fn non_null(nulls: usize) -> bool {
    nulls == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if value < 0 { None } else { Some(value as u64) },
))]
pub(crate) fn tolerance_limit(value: i64) -> Option<u64> {
    if value >= 0 { Some(value as u64) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> expired(end, instant),
))]
pub(crate) fn past_end(end: Option<i64>, instant: i64) -> bool {
    match end { Some(t) => t <= instant, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (previous <= current),
))]
pub(crate) fn in_order(previous: i64, current: i64) -> bool {
    previous <= current
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !expired(end, start),
))]
pub(crate) fn overlaps(end: Option<i64>, start: i64) -> bool {
    match end { Some(stop) => stop > start, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> consumed(time, instant, forward),
))]
pub(crate) fn consume(time: i64, instant: i64, forward: bool) -> bool {
    if forward { time < instant } else { time <= instant }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires before.0 < after.0,
    ensures out == closest(before, after), before.0 <= out <= after.0,
))]
pub(crate) fn nearest(before: (usize, u64), after: (usize, u64)) -> usize {
    if after.1 < before.1 { after.0 } else { before.0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (distance <= limit),
))]
pub(crate) fn within(distance: u64, limit: u64) -> bool {
    distance <= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (outer || matched),
))]
pub(crate) fn emit(matched: bool, outer: bool) -> bool {
    matched || outer
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out { Some(i) => i + 1 == cursor, None => cursor == 0 },
))]
pub(crate) fn predecessor(cursor: usize) -> Option<usize> {
    if cursor == 0 { None } else { Some(cursor - 1) }
}
