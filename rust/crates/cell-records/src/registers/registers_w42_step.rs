//! A ring position takes the leading eight bytes in order, two lowercase hex digits per byte.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn digit(n: int) -> int {
    if n < 10 { 48 + n } else { 97 + (n - 10) }
}

pub(super) open spec fn encoded(byte: u8) -> (int, int) {
    (digit(byte as int / 16), digit(byte as int % 16))
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ =~= digest@.subrange(0, 8),
))]
pub(super) fn ring_prefix(digest: &[u8; 32]) -> [u8; 8] {
    [digest[0], digest[1], digest[2], digest[3], digest[4], digest[5], digest[6], digest[7]]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires n < 16,
    ensures out == digit(n as int),
))]
fn hex_digit(n: u8) -> u8 {
    if n < 10 { 48 + n } else { 87 + n }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out.0 as int, out.1 as int) == encoded(byte),
))]
pub(super) fn hex_pair(byte: u8) -> (u8, u8) {
    (hex_digit(byte / 16), hex_digit(byte % 16))
}
