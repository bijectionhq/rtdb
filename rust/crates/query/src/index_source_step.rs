//! Point-page routing, read-ahead admission, row accounting and temporal pruning.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn can_buffer(enabled: bool, cap: usize, keys: bool, pages: usize) -> bool {
    keys && enabled && pages > 1 && cap == usize::MAX
}

pub open spec fn fits(cap: usize, seen: usize, count: usize) -> bool {
    seen + count <= cap
}

pub open spec fn latest(a: Option<i64>, b: Option<i64>) -> Option<i64> {
    match (a, b) {
        (Some(x), Some(y)) => Some(if x > y { x } else { y }),
        _ => None,
    }
}

pub open spec fn joined(before: (bool, Option<i64>), leaf: (bool, Option<i64>)) -> (bool, Option<i64>) {
    (before.0 || leaf.0, latest(before.1, leaf.1))
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (count > 0),
))]
pub(crate) fn holds_rows(count: usize) -> bool {
    count != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == can_buffer(enabled, cap, keys, pages),
))]
pub(crate) fn buffer_events(enabled: bool, cap: usize, keys: bool, pages: usize) -> bool {
    enabled && cap == usize::MAX && keys && pages > 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (pages > 1 && budgeted),
))]
pub(crate) fn buffer_rows(pages: usize, budgeted: bool) -> bool {
    budgeted && pages > 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (published is None && cap < usize::MAX),
))]
pub(crate) fn requires_count(published: Option<usize>, cap: usize) -> bool {
    published.is_none() && cap != usize::MAX
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (expected is None || expected == Some(actual)),
))]
pub(crate) fn count_matches(expected: Option<usize>, actual: usize) -> bool {
    match expected {
        Some(n) => n == actual,
        None => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == fits(cap, seen, count),
))]
pub(crate) fn within_limit(cap: usize, seen: usize, count: usize) -> bool {
    seen <= cap && count <= cap - seen
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures seen + count <= usize::MAX ==> out == seen + count,
        seen + count > usize::MAX ==> out == usize::MAX,
))]
pub(crate) fn inspected_rows(seen: usize, count: usize) -> usize {
    if count > usize::MAX - seen { usize::MAX } else { seen + count }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (previous || put),
))]
pub(crate) fn matched_put(previous: bool, put: bool) -> bool {
    previous || put
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if matched { reuse } else { None },
))]
pub(crate) fn reuse_page<T>(matched: bool, reuse: Option<T>) -> Option<T> {
    if matched { reuse } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == latest(a, b),
))]
pub(crate) fn newest(a: Option<i64>, b: Option<i64>) -> Option<i64> {
    match (a, b) {
        (Some(x), Some(y)) => Some(if x >= y { x } else { y }),
        (None, _) | (Some(_), None) => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match before {
        Some(prior) => joined(prior, leaf),
        None => leaf,
    },
))]
pub(crate) fn include_leaf(before: Option<(bool, Option<i64>)>, leaf: (bool, Option<i64>)) -> (bool, Option<i64>) {
    match before {
        Some((admitted, time)) => (admitted || leaf.0, newest(time, leaf.1)),
        None => leaf,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match newest { Some(at) => at, None => i64::MAX },
))]
pub(crate) fn sort_time(newest: Option<i64>) -> i64 {
    match newest {
        Some(at) => at,
        None => i64::MAX,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures pages * 96 <= usize::MAX ==> out == pages * 96,
        pages * 96 > usize::MAX ==> out == usize::MAX,
))]
pub(crate) fn scratch_bytes(pages: usize) -> usize {
    if pages > usize::MAX / 96 { usize::MAX } else { pages * 96 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if exhausted { Some(reused) } else { None },
))]
pub(crate) fn retry_serial(exhausted: bool, reused: usize) -> Option<usize> {
    if exhausted { Some(reused) } else { None }
}
