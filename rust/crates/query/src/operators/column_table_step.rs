//! Arrow list admission, memory bounds and cooperative span batching.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn compacted(excess: bool, bound: usize, available: usize) -> bool {
    bound > available || excess
}

pub open spec fn span(rows: usize, remaining: usize) -> usize {
    if rows < remaining { rows } else { remaining }
}

pub open spec fn boundary(remaining: usize, count: usize) -> bool {
    remaining == count
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!metadata && supported),
))]
pub(crate) fn captured_shape(metadata: bool, supported: bool) -> bool {
    !metadata && supported
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (declared != Some(false) && joins),
))]
pub(crate) fn compatible(declared: Option<bool>, joins: bool) -> bool {
    match declared { Some(same) => same && joins, None => joins }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out matches Some(bytes) ==> bytes == size * 8 + 512,
        out is None ==> size * 8 + 512 > usize::MAX,
))]
pub(crate) fn field_reserve(size: usize) -> Option<usize> {
    match size.checked_mul(8) { Some(bytes) => bytes.checked_add(512), None => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (null_row || null_type),
))]
pub(crate) fn empty_list(null_row: bool, null_type: bool) -> bool {
    null_row || null_type
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == compacted(excess, bound, available),
))]
pub(crate) fn compact(excess: bool, bound: usize, available: usize) -> bool {
    excess || bound > available
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (rows > 0 && pages == 1),
))]
pub(crate) fn reuse_page(rows: usize, pages: usize) -> bool {
    rows != 0 && pages == 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (index % 1024 == 0),
))]
pub(crate) fn page_checkpoint(index: usize) -> bool {
    index % 1024 == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (field && logical && physical && actual == expected),
))]
pub(crate) fn page_matches(field: bool, logical: bool, physical: bool, actual: usize, expected: usize) -> bool {
    field && logical && physical && actual == expected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (bytes <= i32::MAX as usize),
))]
pub(crate) fn fits_offset(bytes: usize) -> bool {
    bytes <= i32::MAX as usize
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == span(rows, remaining),
))]
pub(crate) fn span_rows(rows: usize, remaining: usize) -> usize {
    if rows <= remaining { rows } else { remaining }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (count == rows),
))]
pub(crate) fn whole_page(count: usize, rows: usize) -> bool {
    count == rows
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == boundary(remaining, count),
))]
pub(crate) fn checkpoint(remaining: usize, count: usize) -> bool {
    count == remaining
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires count <= remaining,
    ensures out as int == if boundary(remaining, count) { 1024 } else { remaining - count },
))]
pub(crate) fn next_budget(remaining: usize, count: usize) -> usize {
    if checkpoint(remaining, count) { 1024 } else { remaining - count }
}
