//! Normalization, empty footprints and the half-open window returned by two range searches.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn bound(index: usize, limit: usize) -> usize {
    if index < limit { index } else { limit }
}

pub open spec fn intersects(ranges: usize, writes: usize) -> bool {
    ranges > 0 && writes > 0
}

pub open spec fn window(first: usize, end: usize, count: usize) -> (usize, usize) {
    let stop = bound(end, count);
    (bound(first, stop), stop)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (count > 0),
))]
pub(crate) fn has_ranges(count: usize) -> bool {
    count != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (count >= 2),
))]
pub(crate) fn needs_sort(count: usize) -> bool {
    count > 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == intersects(ranges, writes),
))]
pub(crate) fn has_work(ranges: usize, writes: usize) -> bool {
    has_ranges(ranges) && writes != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (count > 1),
))]
pub(crate) fn has_pair(count: usize) -> bool {
    count >= 2
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bound(index, limit), out <= limit,
))]
pub(crate) fn bounded(index: usize, limit: usize) -> usize {
    if index > limit { limit } else { index }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == window(first, end, count), out.0 <= out.1 <= count,
))]
pub(crate) fn shared_window(first: usize, end: usize, count: usize) -> (usize, usize) {
    let stop = bounded(end, count);
    (bounded(first, stop), stop)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires start <= end,
    ensures out == end - start,
))]
pub(crate) fn width(start: usize, end: usize) -> usize {
    end - start
}

/// An inverted pair of search results selects no ranges, just like taking the prefix before skipping.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == window(first, end, count).0,
        out.0 + out.1 == window(first, end, count).1,
))]
pub(crate) fn skip_take(first: usize, end: usize, count: usize) -> (usize, usize) {
    let (start, stop) = shared_window(first, end, count);
    (start, width(start, stop))
}
