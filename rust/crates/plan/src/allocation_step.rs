//! Checked storage bounds for plans, expressions and scan metadata.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn expanded_cost(length: int) -> int {
    8 * length
}

pub open spec fn owned_cost(retained: int) -> int {
    4 * retained
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out { Some(bytes) => bytes == expanded_cost(length as int), None => expanded_cost(length as int) > usize::MAX },
))]
pub(crate) fn expanded_bytes(length: usize) -> Option<usize> {
    length.checked_mul(8)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out { Some(bytes) => bytes == owned_cost(retained as int), None => owned_cost(retained as int) > usize::MAX },
))]
pub(crate) fn owned_bytes(retained: usize) -> Option<usize> {
    retained.checked_mul(4)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out { Some(bytes) => bytes == count * 64, None => count * 64 > usize::MAX },
))]
pub(crate) fn point_bytes(count: usize) -> Option<usize> {
    count.checked_mul(64)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out { Some(bytes) => bytes == capacity * width, None => capacity * width > usize::MAX },
))]
pub(crate) fn page_slots(capacity: usize, width: usize) -> Option<usize> {
    capacity.checked_mul(width)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out { Some(bytes) => bytes == 1024 + length * 8, None => 1024 + length * 8 > usize::MAX },
))]
pub(crate) fn scan_column_name(length: usize) -> Option<usize> {
    let Some(name) = expanded_bytes(length) else { return None };
    name.checked_add(1024)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out { Some(bytes) => bytes == expanded_cost(length + qualifier), None => expanded_cost(length + qualifier) > usize::MAX },
))]
pub(crate) fn qualified_name(length: usize, qualifier: usize) -> Option<usize> {
    let Some(full) = length.checked_add(qualifier) else { return None };
    expanded_bytes(full)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out { Some(bytes) => bytes == ty + name + 2048, None => ty + name + 2048 > usize::MAX },
))]
pub(crate) fn field_bytes(ty: usize, name: usize) -> Option<usize> {
    let Some(pair) = ty.checked_add(name) else { return None };
    pair.checked_add(2048)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out { Some(bytes) => bytes == 2048 + owned_cost(retained as int), None => 2048 + owned_cost(retained as int) > usize::MAX },
))]
pub(crate) fn typed_expression(retained: usize) -> Option<usize> {
    let Some(value) = owned_bytes(retained) else { return None };
    value.checked_add(2048)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Some(total) => total == base + expanded_cost(len as int),
        None => base + expanded_cost(len as int) > usize::MAX,
    },
))]
pub(super) fn charge_name(base: usize, len: usize) -> Option<usize> {
    let Some(extra) = expanded_bytes(len) else { return None };
    base.checked_add(extra)
}
