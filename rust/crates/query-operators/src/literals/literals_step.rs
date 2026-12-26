//! Literal shape checks, Arrow offset limits and allocation bounds.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn can_gather(rows: usize, width: usize) -> bool { rows > 1 && width > 0 }

pub open spec fn offsets(payload: usize) -> bool { payload <= i32::MAX }

pub open spec fn layout(count: usize, payload: usize) -> int { count * 256 + payload + 4096 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (cells == width),
))]
pub(crate) fn row_width(cells: usize, width: usize) -> bool {
    cells == width
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> can_gather(rows, width),
))]
pub(crate) fn try_gather(rows: usize, width: usize) -> bool {
    rows > 1 && width != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> rows * size <= usize::MAX,
        out matches Some(bytes) ==> bytes == rows * size,
))]
pub(crate) fn value_bytes(rows: usize, size: usize) -> Option<usize> {
    rows.checked_mul(size)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> held + more <= usize::MAX,
        out matches Some(bytes) ==> bytes == held + more,
))]
pub(crate) fn plus(held: usize, more: usize) -> Option<usize> {
    held.checked_add(more)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> layout(count, payload) <= usize::MAX,
        out matches Some(bytes) ==> bytes == layout(count, payload),
))]
pub(crate) fn inventory(count: usize, payload: usize) -> Option<usize> {
    let base = match count.checked_mul(256) { Some(n) => n, None => return None };
    match plus(base, payload) {
        Some(n) => plus(n, 4096),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> held + cell * 4 <= usize::MAX,
        out matches Some(bytes) ==> bytes == held + cell * 4,
))]
pub(crate) fn copy_bound(held: usize, cell: usize) -> Option<usize> {
    match cell.checked_mul(4) {
        Some(n) => plus(held, n),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> held + 512 + field <= usize::MAX,
        out matches Some(bytes) ==> bytes == held + 512 + field,
))]
pub(crate) fn field_bytes(held: usize, field: usize) -> Option<usize> {
    match plus(held, 512) {
        Some(n) => plus(n, field),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> payload <= remaining,
        out matches Some(left) ==> left + payload == remaining,
))]
pub(crate) fn offset_room(remaining: usize, payload: usize) -> Option<usize> {
    remaining.checked_sub(payload)
}

/// UTF-8 and binary VALUES columns use nonnegative signed 32-bit offsets.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> used + added <= i32::MAX,
        out matches Some(end) ==> end == used + added,
))]
pub(crate) fn literal_offset(used: usize, added: usize) -> Option<usize> {
    match offset_room(i32::MAX as usize, used) {
        Some(room) if added <= room => Some(used + added),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> offsets(payload),
))]
pub(crate) fn fits_offsets(payload: usize) -> bool {
    payload <= i32::MAX as usize
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (rows == nulls),
))]
pub(crate) fn all_null(rows: usize, nulls: usize) -> bool {
    nulls == rows
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (nulls > 0),
))]
pub(crate) fn nullable(nulls: usize) -> bool {
    nulls != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_type && !metadata && supported),
))]
pub(crate) fn plain_arrow(same_type: bool, metadata: bool, supported: bool) -> bool {
    same_type && !metadata && supported
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (valid || nullable),
))]
pub(crate) fn cell_allowed(valid: bool, nullable: bool) -> bool {
    valid || nullable
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if gathered { 0 } else { rows },
))]
pub(crate) fn scratch_capacity(rows: usize, gathered: bool) -> usize {
    if gathered { 0 } else { rows }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn values_offsets_and_reservation_limits_are_inclusive() {
        let last = i32::MAX as usize;
        assert_eq!(literal_offset(last - 1, 1), Some(last));
        assert_eq!(literal_offset(last, 1), None);
        assert_eq!(literal_offset(usize::MAX, 1), None);
        assert_eq!(inventory(1, usize::MAX - 4352), Some(usize::MAX));
        assert_eq!(inventory(1, usize::MAX - 4351), None);
        assert_eq!(inventory(usize::MAX / 256 + 1, 0), None);
        assert_eq!(field_bytes(256, usize::MAX - 768), Some(usize::MAX));
        assert_eq!(field_bytes(256, usize::MAX - 767), None);
    }

    #[test]
    fn only_a_plain_compatible_parameter_cell_can_skip_evaluation() {
        assert!(plain_arrow(true, false, true));
        assert!(!plain_arrow(false, false, true));
        assert!(!plain_arrow(true, true, true));
        assert!(!plain_arrow(true, false, false));
        assert!(!cell_allowed(false, false));
        assert!(cell_allowed(false, true));
        assert!(try_gather(2, 1));
        assert!(!try_gather(1, 1));
        assert!(!try_gather(2, 0));
        assert_eq!(scratch_capacity(2, true), 0);
        assert_eq!(scratch_capacity(2, false), 2);
    }
}
