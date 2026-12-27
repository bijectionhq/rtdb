//! Work reservations for native geometry requests and WKB replies.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn capped(n: int) -> usize {
    if n > usize::MAX { usize::MAX } else if n < 0 { 0 } else { n as usize }
}

pub open spec fn output_room(bytes: usize, value: usize) -> usize {
    capped(capped(bytes * capped(1 + value)) + 256)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(left + right),
))]
pub(super) fn add(left: usize, right: usize) -> usize {
    if left > usize::MAX - right { usize::MAX } else { left + right }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(count * size),
))]
pub(super) fn storage(count: usize, size: usize) -> usize {
    match count.checked_mul(size) {
        Some(bytes) => bytes,
        None => usize::MAX,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(1 + value),
))]
pub(super) fn encoded_width(value: usize) -> usize {
    add(1, value)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == output_room(bytes, value),
))]
pub(super) fn encoding_room(bytes: usize, value: usize) -> usize {
    add(storage(bytes, encoded_width(value)), 256)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(bytes + parts),
))]
pub(super) fn encoding_steps(bytes: usize, parts: usize) -> usize {
    add(bytes, parts)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == points,
))]
pub(super) fn point_limit(points: u32) -> usize {
    points as usize
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if interpolate { 3usize } else { 1usize },
))]
pub(super) fn geodesic_steps(interpolate: bool) -> usize {
    if interpolate { 3 } else { 1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if bits == 0x8000_0000_0000_0000 { 0 } else { bits },
))]
pub(super) fn accuracy_bits(bits: u64) -> u64 {
    if bits == 0x8000_0000_0000_0000 { 0 } else { bits }
}
