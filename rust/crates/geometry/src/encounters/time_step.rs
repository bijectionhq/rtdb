//! Exact temporal decisions shared by candidate selection and refinement.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Relative offsets span at most 2^64 - 1, even across the entire signed epoch.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 == time - from,
        out.1 == to - from,
        from <= time <= to ==> 0 <= out.0 <= out.1 <= u64::MAX,
))]
pub(super) fn offsets(from: i64, to: i64, time: i64) -> (i128, i128) {
    (time as i128 - from as i128, to as i128 - from as i128)
}

/// Reversed endpoints represent an empty intersection.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 == if a@[0] >= b@[0] { a@[0] } else { b@[0] },
        out.1 == if a@[1] <= b@[1] { a@[1] } else { b@[1] },
))]
pub(super) fn intersection(a: [i64; 2], b: [i64; 2]) -> (i64, i64) {
    let start = if a[0] > b[0] { a[0] } else { b[0] };
    let end = if a[1] < b[1] { a[1] } else { b[1] };
    (start, end)
}

/// A shared endpoint alone is enough for both a tree hull and a leaf.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (a@[0] <= b@[1] && b@[0] <= a@[1]),
))]
pub(super) fn overlaps(a: [i64; 2], b: [i64; 2]) -> bool {
    a[0] <= b[1] && b[0] <= a[1]
}

/// Multiple boxes may identify the same pair across the seam.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (index < other && seen != index && group != other_group),
))]
pub(super) fn fresh_pair(index: usize, other: usize, seen: usize, group: usize, other_group: usize) -> bool {
    other > index && seen != index && group != other_group
}
