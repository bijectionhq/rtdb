//! Big-endian publication coordinates and object-before-page HKDF framing.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn encoded_half(value: u16, bytes: [u8; 2]) -> bool {
    bytes[0] == value / 256 && bytes[1] == value % 256
}

pub open spec fn encoded_word(value: u32, bytes: [u8; 4]) -> bool {
    let high = value / 65536;
    let low = value % 65536;
    &&& bytes[0] == high / 256
    &&& bytes[1] == high % 256
    &&& bytes[2] == low / 256
    &&& bytes[3] == low % 256
}

pub open spec fn coordinates(object: u32, page: u32, parts: ([u8; 4], [u8; 4])) -> bool {
    encoded_word(object, parts.0) && encoded_word(page, parts.1)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == word / 65536,
))]
#[inline]
pub(super) fn upper_half(word: u32) -> u16 {
    (word / 65536) as u16
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == word % 65536,
))]
#[inline]
pub(super) fn lower_half(word: u32) -> u16 {
    (word % 65536) as u16
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == half / 256,
))]
#[inline]
pub(super) fn upper_byte(half: u16) -> u8 {
    (half / 256) as u8
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == half % 256,
))]
#[inline]
pub(super) fn lower_byte(half: u16) -> u8 {
    (half % 256) as u8
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures encoded_half(half, out),
))]
#[inline]
pub(super) fn half_bytes(half: u16) -> [u8; 2] {
    [upper_byte(half), lower_byte(half)]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures encoded_word(word, out),
))]
#[inline]
pub(super) fn word_bytes(word: u32) -> [u8; 4] {
    let high = half_bytes(upper_half(word));
    let low = half_bytes(lower_half(word));
    [high[0], high[1], low[0], low[1]]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures coordinates(object, page, out),
))]
#[inline]
pub(super) fn leaf_bytes(object: u32, page: u32) -> ([u8; 4], [u8; 4]) {
    (word_bytes(object), word_bytes(page))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out[0] == object, out[1] == page,
))]
#[inline]
pub(super) fn page_info<'a>(object: &'a [u8], page: &'a [u8]) -> [&'a [u8]; 2] {
    [object, page]
}
