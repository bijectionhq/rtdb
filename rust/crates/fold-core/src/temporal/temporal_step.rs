//! Polygon shape, temporal bounds and checked history allocation.
//! Mounted by `verification/verus/w13_c03_steps`.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn shape(bounds: usize, cells: usize) -> bool {
    (bounds == 0 && cells == 0) || bounds as int == cells as int + 1
}

pub open spec fn added(lower: bool, upper: bool) -> int {
    (if lower { 1int } else { 0int }) + (if upper { 1int } else { 0int })
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == shape(bounds, cells),
))]
pub(crate) fn polygon_shape(bounds: usize, cells: usize) -> bool {
    if bounds == 0 { cells == 0 } else { bounds - 1 == cells }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires first <= last, last < usize::MAX,
    ensures
        out as int == last as int - first as int + 1,
))]
pub(crate) fn range_count(first: usize, last: usize) -> usize {
    last - first + 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (if cells as int + 1 <= usize::MAX as int {
            Some((cells as int + 1) as usize)
        } else { None }),
))]
pub(crate) fn bound_count(cells: usize) -> Option<usize> {
    cells.checked_add(1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (upper == cap),
))]
pub(crate) fn cap_matches(upper: i64, cap: i64) -> bool {
    upper == cap
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out as int == added(lower_missing, upper_missing),
))]
pub(crate) fn insertions(lower_missing: bool, upper_missing: bool) -> usize {
    let lower = if lower_missing { 1usize } else { 0usize };
    if upper_missing { lower + 1 } else { lower }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires inserts <= 2,
    ensures
        out == (if cells as int + inserts as int <= usize::MAX as int {
            Some((cells as int + inserts as int) as usize)
        } else { None }),
))]
pub(crate) fn required_cells(cells: usize, inserts: usize) -> Option<usize> {
    cells.checked_add(inserts)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (required > capacity),
))]
pub(crate) fn needs_growth(required: usize, capacity: usize) -> bool {
    required > capacity
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == if capacity as int * 2 > usize::MAX as int { None }
            else if capacity as int * 2 < required { Some(required) }
            else { Some((capacity as int * 2) as usize) },
))]
pub(crate) fn grown_capacity(capacity: usize, required: usize) -> Option<usize> {
    match capacity.checked_mul(2) {
        Some(double) => Some(if double < required { required } else { double }),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (if system as int + valid as int <= usize::MAX as int {
            Some((system as int + valid as int) as usize)
        } else { None }),
))]
pub(crate) fn ceiling_slots(system: usize, valid: usize) -> Option<usize> {
    system.checked_add(valid)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == if count as int * width as int + 256 <= usize::MAX as int {
            Some((count as int * width as int + 256) as usize)
        } else { None },
))]
pub(crate) fn allocation_bytes(count: usize, width: usize) -> Option<usize> {
    match count.checked_mul(width) {
        Some(payload) => payload.checked_add(256),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (rows == capacity),
))]
pub(crate) fn rows_full(rows: usize, capacity: usize) -> bool {
    rows == capacity
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (valid && system),
))]
pub(crate) fn overlaps_both(valid: bool, system: bool) -> bool {
    valid && system
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (applies && !(basis && erase)),
))]
pub(crate) fn visit_event(applies: bool, basis: bool, erase: bool) -> bool {
    applies && !(basis && erase)
}

/// Vec reservations count slots beyond the current length.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == if next < rows { None } else { Some((next as int - rows as int) as usize) },
))]
pub(crate) fn additional_rows(next: usize, rows: usize) -> Option<usize> {
    next.checked_sub(rows)
}
