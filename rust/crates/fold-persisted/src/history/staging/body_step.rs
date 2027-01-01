//! Manifest lengths and the canonical sequence of clear staged body rows.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub closed spec fn needs_empty_row(index: usize) -> bool {
    index == 0
}

pub open spec fn row_due(remaining: usize, index: usize) -> bool {
    remaining > 0 || index == 0
}

pub open spec fn width(left: usize, limit: usize) -> usize {
    if left < limit { left } else { limit }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bytes,
))]
pub(super) fn manifest_size(bytes: usize) -> u64 {
    bytes as u64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == index,
))]
pub(super) fn tree_index(index: usize) -> u64 {
    index as u64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> needs_empty_row(index),
))]
pub(super) fn add_empty_row(index: usize) -> bool {
    index < 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == bytes@,
))]
pub(super) fn copy_bytes(bytes: &[u8]) -> Vec<u8> {
    let mut copy = Vec::with_capacity(bytes.len());
    copy.extend_from_slice(bytes);
    copy
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0@ == key@, out.1@ == chunk@,
))]
pub(super) fn tree_fields(key: &[u8; 8], chunk: &[u8]) -> (Vec<u8>, Vec<u8>) {
    (copy_bytes(key), copy_bytes(chunk))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> row_due(remaining, index),
))]
pub(super) fn has_row(remaining: usize, index: usize) -> bool {
    remaining != 0 || add_empty_row(index)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == width(left, limit), out <= left, out <= limit,
))]
pub(super) fn page_width(left: usize, limit: usize) -> usize {
    if left > limit { limit } else { left }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires limit > 0,
    ensures
        out.0@ == rest@.subrange(0, width(rest@.len() as usize, limit) as int),
        out.1@ == rest@.subrange(width(rest@.len() as usize, limit) as int, rest@.len() as int),
        rest@.len() > 0 ==> out.1@.len() < rest@.len(),
))]
pub(super) fn take_page(rest: &[u8], limit: usize) -> (&[u8], &[u8]) {
    rest.split_at(page_width(rest.len(), limit))
}
