//! Half-open delete windows and the prefix of versions checked for write permission.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn reaches(start: i64, end: Option<i64>) -> bool {
    end matches Some(limit) ==> start < limit
}

pub open spec fn intersects(a: i64, b: Option<i64>, c: i64, d: Option<i64>) -> bool {
    reaches(a, d) && reaches(c, b)
}

pub open spec fn remaining(index: int, count: int) -> bool { index < count }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> start < limit,
))]
pub(crate) fn before_limit(start: i64, limit: i64) -> bool {
    start < limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == reaches(start, end),
))]
pub(crate) fn before_end(start: i64, end: Option<i64>) -> bool {
    match end {
        Some(limit) => before_limit(start, limit),
        None => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == intersects(from, to, since, until),
))]
pub(crate) fn delete_overlaps(from: i64, to: Option<i64>, since: i64, until: Option<i64>) -> bool {
    before_end(since, to) && before_end(from, until)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == 0,
))]
pub(crate) fn first_version() -> usize {
    0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == remaining(index as int, count as int),
))]
pub(crate) fn has_version(index: usize, count: usize) -> bool {
    index < count
}

#[allow(clippy::indexing_slicing, reason = "The scan guard proves the index is in bounds.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires index < held@.len(),
    ensures out == held@[index as int],
))]
pub(crate) fn version_at<T: Copy>(held: &[T], index: usize) -> T {
    held[index]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires index < _count,
    ensures out == index + 1, out <= _count,
))]
pub(crate) fn advance(index: usize, _count: usize) -> usize {
    index + 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> checked == count,
))]
pub(crate) fn all_checked(checked: usize, count: usize) -> bool {
    checked == count
}
