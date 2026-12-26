//! Exact temporal decisions shared by candidate selection and refinement.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Identity and closed time span of a motion reached through one of its boxes.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Visit {
    pub index: usize,
    pub group: usize,
    pub span: [i64; 2],
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: encounter_pairs = RTDB.Read.EncounterPairs.overlap
pub open spec fn closed_overlap(a0: i64, a1: i64, b0: i64, b1: i64) -> bool {
    a0 <= b1 && b0 <= a1
}

// lean-link: encounter_pairs = RTDB.Read.EncounterPairs.commonSpan
pub open spec fn intersection_spec(a0: i64, a1: i64, b0: i64, b1: i64) -> (i64, i64) {
    (if a0 >= b0 { a0 } else { b0 }, if a1 <= b1 { a1 } else { b1 })
}

// lean-link: encounter_pairs = RTDB.Read.EncounterPairs.relativeTime
pub open spec fn offsets_spec(start: i64, end: i64, instant: i64) -> (int, int) {
    (instant - start, end - start)
}

// lean-link: encounter_pairs = RTDB.Read.EncounterPairs.fresh
pub open spec fn fresh_visit(index: usize, other: usize, seen: usize, group: usize, other_group: usize) -> bool {
    index < other && seen != index && group != other_group
}

// lean-link: encounter_pairs = RTDB.Read.EncounterPairs.exceeded
pub open spec fn record_pair_spec(selected: nat, maximum: nat) -> bool {
    selected > maximum
}

pub open spec fn eligible(left: Visit, right: Visit, seen: usize) -> bool {
    fresh_visit(left.index, right.index, seen, left.group, right.group)
        && closed_overlap(left.span@[0], left.span@[1], right.span@[0], right.span@[1])
}

}

/// Relative offsets span at most 2^64 - 1, even across the entire signed epoch.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out.0 as int, out.1 as int) == offsets_spec(from, to, time),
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
        out == intersection_spec(a@[0], a@[1], b@[0], b@[1]),
        out.0 == if a@[0] >= b@[0] { a@[0] } else { b@[0] },
        out.1 == if a@[1] <= b@[1] { a@[1] } else { b@[1] },
        a@[0] <= a@[1] && b@[0] <= b@[1] ==>
            (out.0 <= out.1) == closed_overlap(a@[0], a@[1], b@[0], b@[1]),
))]
pub(super) fn intersection(a: [i64; 2], b: [i64; 2]) -> (i64, i64) {
    let start = if a[0] > b[0] { a[0] } else { b[0] };
    let end = if a[1] < b[1] { a[1] } else { b[1] };
    (start, end)
}

/// A shared endpoint alone is enough for both a tree hull and a leaf.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == closed_overlap(a@[0], a@[1], b@[0], b@[1]),
))]
pub(super) fn overlaps(a: [i64; 2], b: [i64; 2]) -> bool {
    a[0] <= b[1] && b[0] <= a[1]
}

/// Multiple boxes may identify the same pair across the seam.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == fresh_visit(index, other, seen, group, other_group),
))]
pub(super) fn fresh_pair(index: usize, other: usize, seen: usize, group: usize, other_group: usize) -> bool {
    other > index && seen != index && group != other_group
}

/// Record the first qualifying hit and tell the tree whether the whole result must be refused.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == record_pair_spec(final(selected)@.len(), maximum as nat),
        out == (final(selected)@.len() > maximum),
        if eligible(left, right, *old(seen)) {
            &&& *final(seen) == left.index
            &&& final(selected)@ == old(selected)@.push((left.index, right.index))
        } else {
            &&& *final(seen) == *old(seen)
            &&& final(selected)@ == old(selected)@
        },
))]
pub(super) fn record_pair(
    left: Visit,
    right: Visit,
    seen: &mut usize,
    selected: &mut Vec<(usize, usize)>,
    maximum: usize,
) -> bool {
    if fresh_pair(left.index, right.index, *seen, left.group, right.group)
        && overlaps(left.span, right.span)
    {
        *seen = left.index;
        selected.push((left.index, right.index));
    }
    selected.len() > maximum
}
