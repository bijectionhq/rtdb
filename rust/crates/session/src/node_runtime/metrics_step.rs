//! Metric reservation bounds, row capacity and the unlimited allocator sentinel.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn bounded(size: int) -> Option<usize> {
    if 0 <= size <= usize::MAX { Some(size as usize) } else { None }
}

pub open spec fn per_database(name: int) -> int { (name + 1024) * 3 }
pub open spec fn capacity(count: int) -> int { 9 + count * 4 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == 512,
))]
#[inline]
pub(super) fn node_bytes() -> usize {
    512
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == 8192,
))]
#[inline]
pub(super) fn base_reservation() -> usize {
    8192
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bounded(name + 1024),
))]
#[inline]
pub(super) fn metric_bytes(name: usize) -> Option<usize> {
    if name > usize::MAX - 1024 { None } else { Some(name + 1024) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bounded(per_database(name as int)),
))]
#[inline]
pub(super) fn database_bytes(name: usize) -> Option<usize> {
    match metric_bytes(name) {
        Some(size) => if size > usize::MAX / 3 { None } else { Some(size * 3) },
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bounded(bytes + per_database(name as int)),
))]
#[inline]
pub(super) fn reserve_database(bytes: usize, name: usize) -> Option<usize> {
    match database_bytes(name) {
        Some(cost) => if bytes > usize::MAX - cost { None } else { Some(bytes + cost) },
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bounded(count * 4),
))]
#[inline]
pub(super) fn database_rows(count: usize) -> Option<usize> {
    if count > usize::MAX / 4 { None } else { Some(count * 4) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bounded(capacity(count as int)),
))]
#[inline]
pub(super) fn row_capacity(count: usize) -> Option<usize> {
    match database_rows(count) {
        Some(rows) => if rows > usize::MAX - 9 { None } else { Some(9 + rows) },
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if limit == usize::MAX { None } else { Some(limit) },
))]
#[inline]
pub(super) fn finite_limit(limit: usize) -> Option<usize> {
    if limit < usize::MAX { Some(limit) } else { None }
}
