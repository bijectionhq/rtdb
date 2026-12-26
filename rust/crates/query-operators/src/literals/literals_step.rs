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
