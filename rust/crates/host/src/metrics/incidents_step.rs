//! Incident counter capacity, fallback routing and label selection.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn slots(keys: usize) -> Option<usize> {
    if keys < usize::MAX { Some((keys + 1) as usize) } else { None }
}

pub open spec fn last(count: usize) -> usize {
    if count > 0 { (count - 1) as usize } else { 0 }
}

pub open spec fn storage(count: usize, size: usize) -> Option<usize> {
    if count * size <= usize::MAX { Some((count * size) as usize) } else { None }
}

pub open spec fn charged(bytes: usize) -> Option<usize> {
    if bytes + 256 <= usize::MAX { Some((bytes + 256) as usize) } else { None }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == slots(keys),
))]
pub(crate) fn series_count(keys: usize) -> Option<usize> {
    keys.checked_add(1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == storage(count, size),
))]
pub(crate) fn series_bytes(count: usize, size: usize) -> Option<usize> {
    count.checked_mul(size)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == charged(bytes),
))]
pub(crate) fn with_overhead(bytes: usize) -> Option<usize> {
    bytes.checked_add(256)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match slots(keys) {
        None => None,
        Some(n) => match storage(n, size) { None => None, Some(bytes) => charged(bytes) },
    },
))]
pub(crate) fn reservation(keys: usize, size: usize) -> Option<usize> {
    let Some(count) = series_count(keys) else { return None };
    let Some(bytes) = series_bytes(count, size) else { return None };
    with_overhead(bytes)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires count > 0,
    ensures out == last(count), out < count,
))]
pub(crate) fn fallback_index(count: usize) -> usize {
    count - 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> kind && code,
))]
pub(crate) fn same_key(kind: bool, code: bool) -> bool {
    kind && code
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !fallback,
))]
pub(crate) fn registered(fallback: bool) -> bool {
    !fallback
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if fallback { None } else { Some(code) },
))]
pub(crate) fn code_tag<T>(fallback: bool, code: T) -> Option<T> {
    if registered(fallback) { Some(code) } else { None }
}
