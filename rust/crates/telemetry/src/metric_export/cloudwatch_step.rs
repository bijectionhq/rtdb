//! Encoded request bounds, reservation accounting and first failure selection.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn bounded(bytes: int) -> Option<usize> {
    if 0 <= bytes <= usize::MAX { Some(bytes as usize) } else { None }
}

pub open spec fn admitted(used: usize, point: usize) -> Option<usize> {
    if used + point <= 1_048_576 { Some((used + point) as usize) } else { None }
}

pub open spec fn first<T>(held: Option<T>, next: Option<T>) -> Option<T> {
    match held { Some(_) => held, None => next }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bounded(8 * namespace + 65_536),
))]
pub(crate) fn publisher_bytes(namespace: usize) -> Option<usize> {
    let Some(text) = namespace.checked_mul(8) else { return None };
    text.checked_add(65_536)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bounded(6 * namespace + 4096),
))]
pub(crate) fn namespace_bytes(namespace: usize) -> Option<usize> {
    let Some(text) = namespace.checked_mul(6) else { return None };
    text.checked_add(4096)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bounded(6 * name + 2048),
))]
pub(crate) fn metric_bytes(name: usize) -> Option<usize> {
    let Some(text) = name.checked_mul(6) else { return None };
    text.checked_add(2048)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bounded(bound + 6 * (key + value) + 512),
))]
pub(crate) fn dimension_bytes(bound: usize, key: usize, value: usize) -> Option<usize> {
    let Some(text) = key.checked_add(value) else { return None };
    let Some(encoded) = text.checked_mul(6) else { return None };
    let Some(extra) = encoded.checked_add(512) else { return None };
    bound.checked_add(extra)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bounded(name + namespace + 2048),
))]
pub(crate) fn metric_strings(name: usize, namespace: usize) -> Option<usize> {
    let Some(text) = name.checked_add(namespace) else { return None };
    text.checked_add(2048)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bounded(held + key + value + 512),
))]
pub(crate) fn tag_strings(held: usize, key: usize, value: usize) -> Option<usize> {
    let Some(text) = held.checked_add(key) else { return None };
    let Some(both) = text.checked_add(value) else { return None };
    both.checked_add(512)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bounded(held + 32 * strings),
))]
pub(crate) fn request_bytes(held: usize, strings: usize) -> Option<usize> {
    let Some(bytes) = strings.checked_mul(32) else { return None };
    held.checked_add(bytes)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == admitted(used, point),
))]
pub(crate) fn batch_end(used: usize, point: usize) -> Option<usize> {
    let Some(end) = used.checked_add(point) else { return None };
    if end <= 1_048_576 { Some(end) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if remaining < 1000 { remaining } else { 1000 },
))]
pub(crate) fn point_cap(remaining: usize) -> usize {
    if remaining <= 1000 { remaining } else { 1000 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if count == 0 { None } else { Some(count) },
))]
pub(crate) fn nonempty(count: usize) -> Option<usize> {
    if count > 0 { Some(count) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == first(held, next),
))]
pub(crate) fn first_failure<T>(held: Option<T>, next: Option<T>) -> Option<T> {
    match held { Some(error) => Some(error), None => next }
}
