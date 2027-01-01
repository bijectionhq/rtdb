//! Funding, routing and forward progress for artefact reads.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn end(start: u64, length: u64) -> int {
    start as int + length as int
}

pub open spec fn chunk(start: u64, size: u64) -> int {
    if size <= start { 0 } else if size - start > 1_048_576 { 1_048_576 } else { size - start }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out >= allocated, out >= requested, out == allocated || out == requested,
))]
pub(crate) fn retained_bytes(allocated: usize, requested: usize) -> usize {
    if allocated > requested { allocated } else { requested }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if bytes == 0 { None } else { Some(bytes) },
))]
pub(crate) fn scratch_request(bytes: usize) -> Option<usize> {
    if bytes == 0 { None } else { Some(bytes) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if position == 0 { sealed } else { None },
))]
pub(crate) fn sealed_read<T>(position: u64, sealed: Option<T>) -> Option<T> {
    if position == 0 { sealed } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires end(position, length) <= u64::MAX,
    ensures out == end(position, length),
))]
pub(crate) fn range_end(position: u64, length: u64) -> u64 {
    position + length
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> plaintext == catalog,
))]
pub(crate) fn length_matches(plaintext: u64, catalog: u64) -> bool {
    plaintext == catalog
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> chunk(position, size) > 0,
))]
pub(crate) fn needs_part(position: u64, size: u64) -> bool {
    position < size
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires position < size,
    ensures out == chunk(position, size), 0 < out <= 1_048_576, end(position, out) <= size,
))]
pub(crate) fn part_length(position: u64, size: u64) -> u64 {
    let left = size - position;
    if left > 1_048_576 { 1_048_576 } else { left }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires position < size,
    ensures out == position + chunk(position, size), position < out <= size,
))]
pub(crate) fn after_part(position: u64, size: u64) -> u64 {
    range_end(position, part_length(position, size))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if position < size { Some((chunk(position, size) as u64, (position + chunk(position, size)) as u64)) } else { None },
))]
pub(crate) fn download_part(position: u64, size: u64) -> Option<(u64, u64)> {
    if !needs_part(position, size) { return None; }
    Some((part_length(position, size), after_part(position, size)))
}
