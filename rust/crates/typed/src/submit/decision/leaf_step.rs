//! Decision leaves preserve every byte.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == bytes@))]
pub(super) fn utf8(bytes: &[u8]) -> &[u8] {
    bytes
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == key@))]
pub(super) fn row_bytes(key: &[u8]) -> &[u8] {
    key
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == id@))]
pub(super) fn event_bytes(id: &[u8; 16]) -> &[u8; 16] {
    id
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires value != 0,
    ensures out == value, out != 0,
))]
pub(super) fn raised_word(value: u64) -> u64 {
    value
}
