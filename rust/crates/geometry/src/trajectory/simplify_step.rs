//! Inclusive source spans, their interior candidates and the work of simplifying a run.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: spatial_distance = RTDB.Query.Binary64.hasCandidate
pub open spec fn splittable(first: int, last: int) -> bool { first + 1 < last }

// lean-link: spatial_distance = RTDB.Query.Binary64.candidateCount
pub open spec fn interior(first: int, last: int) -> int {
    if splittable(first, last) { last - first - 1 } else { 0 }
}

// lean-link: spatial_distance = RTDB.Query.Binary64.sourceIndex
pub open spec fn original(first: int, offset: int) -> int { first + 1 + offset }

pub open spec fn capped(bytes: int) -> usize {
    if bytes > usize::MAX { usize::MAX } else { bytes as usize }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> count < 3,
        (out is Some) == splittable(0, count - 1),
        out matches Some(last) ==> last + 1 == count && splittable(0, last as int),
))]
pub(super) fn initial_end(count: usize) -> Option<usize> {
    if count < 3 { None } else { Some(count - 1) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == splittable(first as int, last as int),
))]
pub(super) fn has_interior(first: usize, last: usize) -> bool {
    first < last && last - first > 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires splittable(first as int, last as int),
    ensures out == interior(first as int, last as int),
))]
pub(super) fn interior_count(first: usize, last: usize) -> usize {
    last - first - 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires first < usize::MAX,
    ensures out == original(first as int, 0),
))]
pub(super) fn interior_start(first: usize) -> usize { first + 1 }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires first + 1 + offset <= usize::MAX,
    ensures out == original(first as int, offset as int),
))]
pub(super) fn source_index(first: usize, offset: usize) -> usize {
    interior_start(first) + offset
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires first < winner < last,
    ensures
        out == ((first, winner, cap), (winner, last, cap)),
        interior(out.0.0 as int, out.0.1 as int) + interior(out.1.0 as int, out.1.1 as int) + 1
            == interior(first as int, last as int),
))]
pub(super) fn children<T: Copy>(first: usize, winner: usize, last: usize, cap: T) -> ((usize, usize, T), (usize, usize, T)) {
    ((first, winner, cap), (winner, last, cap))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capped(count * 40)))]
pub(super) fn run_bytes(count: usize) -> usize { count.saturating_mul(40) }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capped(count * 64)))]
pub(super) fn candidate_bytes(count: usize) -> usize { count.saturating_mul(64) }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if count < 2 { 2 } else { count as int },
))]
pub(super) fn sort_base(count: usize) -> usize {
    if count < 2 { 2 } else { count }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires log < 64,
    ensures out == capped(count * (log + 1)),
))]
pub(super) fn sort_work(count: usize, log: u32) -> usize {
    count.saturating_mul(log as usize + 1)
}
