//! Root selection, bounded counting and freshness of retained bytes.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn total(bytes: int, size: int) -> int {
    if bytes + size > u64::MAX { u64::MAX as int } else { bytes + size }
}

pub open spec fn exact(empty: bool, bare: bool, through: u64) -> bool {
    through == 0 && bare && empty
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if published { through } else { 0u64 },
))]
pub(crate) fn root_position(published: bool, through: u64) -> u64 {
    if published { through } else { 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (exact(empty, bare, through)),
))]
pub(crate) fn is_exact(empty: bool, bare: bool, through: u64) -> bool {
    empty && bare && through == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (size == expected),
))]
pub(crate) fn same_size(size: u64, expected: u64) -> bool {
    size == expected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if equal { Some(size) } else { None },
))]
pub(crate) fn matched_size(size: u64, equal: bool) -> Option<u64> {
    if equal { Some(size) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == total(bytes as int, size as int),
))]
pub(crate) fn add_size(bytes: u64, size: u64) -> u64 {
    if size > u64::MAX - bytes { u64::MAX } else { bytes + size }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match bytes {
        Some(n) => Some(total(n as int, size as int) as u64),
        None => Some(size),
    },
))]
pub(crate) fn counted(bytes: Option<u64>, size: u64) -> Option<u64> {
    match bytes {
        Some(n) => Some(add_size(n, size)),
        None => Some(size),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (seen == limit),
))]
pub(crate) fn full(seen: usize, limit: usize) -> bool {
    seen == limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (found || !index),
))]
pub(crate) fn keep_walking(index: bool, found: bool) -> bool {
    found || !index
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (observed != version),
))]
pub(crate) fn changed(version: u64, observed: u64) -> bool {
    observed != version
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match measured { Some(bound) => bound, None => unavailable },
))]
pub(crate) fn available<T>(measured: Option<T>, unavailable: T) -> T {
    match measured {
        Some(bound) => bound,
        None => unavailable,
    }
}
