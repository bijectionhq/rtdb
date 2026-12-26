//! Top-k numeric key admission, stable positions, heap growth and memory charges.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn can_push(held: usize, limit: usize) -> bool { held < limit }
pub open spec fn rank(index: usize) -> int { index + 1 }
pub open spec fn funded(total: usize, budget: usize) -> bool { total <= budget }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (expected_float == is_float),
))]
pub(crate) fn numeric_kind(expected_float: bool, is_float: bool) -> bool {
    expected_float == is_float
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (rows > 0),
))]
pub(crate) fn nonempty(rows: usize) -> bool {
    rows > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (can_push(held, limit)),
))]
pub(crate) fn has_room(held: usize, limit: usize) -> bool {
    held < limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (held == capacity),
))]
pub(crate) fn needs_growth(held: usize, capacity: usize) -> bool {
    held == capacity
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires seen + row <= usize::MAX,
    ensures out == seen + row,
))]
pub(crate) fn input_position(seen: usize, row: usize) -> usize {
    seen + row
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires index < i64::MAX,
    ensures out == rank(index),
))]
pub(crate) fn ordinal(index: usize) -> i64 {
    index as i64 + 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> current + additional <= usize::MAX,
        out matches Some(total) ==> total == current + additional,
))]
pub(crate) fn reserved(current: usize, additional: usize) -> Option<usize> {
    current.checked_add(additional)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (funded(total, budget)),
))]
pub(crate) fn fits(total: usize, budget: usize) -> bool {
    total <= budget
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 2 * size <= usize::MAX,
    ensures out == 2 * size,
))]
pub(crate) fn double_charge(size: usize) -> usize {
    2 * size
}
