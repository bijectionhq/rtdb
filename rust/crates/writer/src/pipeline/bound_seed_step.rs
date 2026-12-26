//! Bound seed walk eligibility, paging and settlement.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn boundary(rows: usize, limit: usize) -> Option<usize> {
    if rows > 0 && rows == limit { Some((rows - 1) as usize) } else { None }
}

pub open spec fn settled(applied: bool, cursor: Option<usize>) -> Option<bool> {
    if applied { Some(cursor is None) } else { None }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (put_in_seed_table == Some(true)),
))]
pub(crate) fn writes_seed(put_in_seed_table: Option<bool>) -> bool {
    matches!(put_in_seed_table, Some(true))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 && !out.1,
))]
pub(crate) fn armed_walk() -> (bool, bool) {
    (true, false)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires size > 0,
    ensures out == if armed { Some(size) } else { None },
))]
pub(crate) fn first_request(armed: bool, size: usize) -> Option<usize> {
    if armed { Some(size) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == boundary(rows, limit),
))]
pub(crate) fn page_cursor(rows: usize, limit: usize) -> Option<usize> {
    if rows != 0 && rows == limit { Some(rows - 1) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == settled(applied, cursor),
))]
pub(crate) fn page_result(applied: bool, cursor: Option<usize>) -> Option<bool> {
    if applied { Some(cursor.is_none()) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (resident || flushed),
))]
pub(crate) fn seed_table_present(resident: bool, flushed: bool) -> bool {
    resident || flushed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (previous || live),
))]
pub(crate) fn generation_ended(previous: bool, live: bool) -> bool {
    previous || live
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if visible_rows > 0 { Some(0usize) } else { None },
))]
pub(crate) fn visible_seed(visible_rows: usize) -> Option<usize> {
    if visible_rows == 0 { None } else { Some(0) }
}
