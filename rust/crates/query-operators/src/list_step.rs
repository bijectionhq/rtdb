//! Packed list memory accounting, page lengths and ordinality scope.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn ordinal(relation: bool, rows: i64) -> Option<i64> {
    if relation { Some(rows) } else { None }
}

pub open spec fn prior(rows: Option<i64>) -> i64 {
    match rows { Some(count) => count, None => 0 }
}

pub open spec fn fits(bytes: int) -> bool { 0 <= bytes <= usize::MAX }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> (shared <= total && fits(total - shared + overhead)),
        out matches Some(n) ==> n == total - shared + overhead,
))]
pub(crate) fn base_bytes(total: usize, shared: usize, overhead: usize) -> Option<usize> {
    match total.checked_sub(shared) {
        Some(owned) => owned.checked_add(overhead),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> fits(base + field),
        out matches Some(n) ==> n == base + field,
))]
pub(crate) fn occupied_bytes(base: usize, field: usize) -> Option<usize> {
    base.checked_add(field)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> fits(occupied + field + 64),
        out matches Some(n) ==> n == occupied + field + 64,
))]
pub(crate) fn rename_bound(occupied: usize, field: usize) -> Option<usize> {
    match occupied.checked_add(field) {
        Some(bytes) => bytes.checked_add(64),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> fits(occupied + field * 8),
        out matches Some(n) ==> n == occupied + field * 8,
))]
pub(crate) fn metadata_bound(occupied: usize, field: usize) -> Option<usize> {
    match field.checked_mul(8) {
        Some(extra) => occupied.checked_add(extra),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match logical {
        None => out == Some(occupied),
        Some(extra) => (out is Some <==> fits(occupied + extra))
            && (out matches Some(n) ==> n == occupied + extra),
    },
))]
pub(crate) fn retained_bytes(occupied: usize, logical: Option<usize>) -> Option<usize> {
    match logical {
        None => Some(occupied),
        Some(bytes) => occupied.checked_add(bytes),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if width <= i32::MAX { width as int } else { i32::MAX as int },
))]
pub(crate) fn temporal_cap(width: usize) -> usize {
    if width < i32::MAX as usize { width } else { i32::MAX as usize }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> offset < end,
        out matches Some(len) ==> len > 0 && offset + len == end,
))]
pub(crate) fn page_length(offset: usize, end: usize) -> Option<usize> {
    if offset < end { Some(end - offset) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ordinal(relation, 0),
))]
pub(crate) fn initial_rows(relation: bool) -> Option<i64> {
    if relation { Some(0) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == prior(rows),
))]
pub(crate) fn prior_rows(rows: Option<i64>) -> i64 {
    match rows {
        Some(count) => count,
        None => 0,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ordinal(rows is Some, end),
))]
pub(crate) fn after_page(rows: Option<i64>, end: i64) -> Option<i64> {
    match rows {
        Some(_) => Some(end),
        None => None,
    }
}
