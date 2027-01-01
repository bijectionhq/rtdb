//! Peer request framing and the byte counts on either side of the wire.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn prefix(length: Seq<u8>, key: Seq<u8>) -> Seq<u8> {
    length + key
}

pub open spec fn ranged(frame: Seq<u8>, start: Seq<u8>, end: Seq<u8>) -> Seq<u8> {
    frame + start + end
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (0u64, u64::MAX),
))]
pub(super) fn whole_bounds() -> (u64, u64) {
    (0, u64::MAX)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bytes,
))]
pub(super) fn range_limit(bytes: usize) -> u64 {
    bytes as u64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires bytes <= u32::MAX,
    ensures out == bytes,
))]
pub(super) fn hit_length(bytes: usize) -> u32 {
    bytes as u32
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == stated,
))]
pub(super) fn reported_size(stated: u32) -> usize {
    stated as usize
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == frame@ + field@,
))]
pub(super) fn append_field(frame: Vec<u8>, field: &[u8]) -> Vec<u8> {
    let mut bytes = frame;
    bytes.extend_from_slice(field);
    bytes
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == prefix(length@, key@),
))]
pub(super) fn key_frame(capacity: usize, length: &[u8; 4], key: &[u8]) -> Vec<u8> {
    let header = append_field(Vec::with_capacity(capacity), length);
    append_field(header, key)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == ranged(frame@, start@, end@),
))]
pub(super) fn range_frame(frame: Vec<u8>, start: &[u8; 8], end: &[u8; 8]) -> Vec<u8> {
    let lower = append_field(frame, start);
    append_field(lower, end)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == ranged(prefix(length@, key@), start@, end@),
))]
pub(super) fn request_frame(
    capacity: usize, length: &[u8; 4], key: &[u8], start: &[u8; 8], end: &[u8; 8],
) -> Vec<u8> {
    let frame = key_frame(capacity, length, key);
    range_frame(frame, start, end)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> same_route && available > 0,
))]
pub(super) fn try_idle(same_route: bool, available: usize) -> bool {
    same_route && available != 0
}
