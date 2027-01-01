//! Catalog keys use two lowercase hexadecimal digits per UUID byte, in wire order.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn digit(n: int) -> int {
    if n < 10 { n + 48 } else { n + 87 }
}

pub open spec fn key_pair(byte: u8) -> (int, int) {
    (digit(byte as int / 16), digit(byte as int % 16))
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires bytes <= usize::MAX / 2,
    ensures out == 2 * bytes,
))]
pub(crate) fn catalog_width(bytes: usize) -> usize {
    bytes * 2
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == byte as int / 16, out < 16,
))]
pub(crate) fn high(byte: u8) -> u8 {
    byte / 16
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == byte as int % 16, out < 16,
))]
pub(crate) fn low(byte: u8) -> u8 {
    byte % 16
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires n < 10,
    ensures out == n + 48,
))]
pub(crate) fn decimal(n: u8) -> u8 {
    48 + n
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 10 <= n < 16,
    ensures out == n + 87,
))]
pub(crate) fn letter(n: u8) -> u8 {
    87 + n
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires n < 16,
    ensures out as int == digit(n as int),
))]
pub(crate) fn hex_digit(n: u8) -> u8 {
    if n < 10 { decimal(n) } else { letter(n) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out.0 as int, out.1 as int) == key_pair(byte),
))]
pub(crate) fn catalog_pair(byte: u8) -> (u8, u8) {
    (hex_digit(high(byte)), hex_digit(low(byte)))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (published == requested),
))]
pub(crate) fn selected_worker(published: u128, requested: u128) -> bool {
    published == requested
}

/// Whether an ended database keeps its root at `through` for replay. `held_until` is the end of its retention, if it has one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (held_until is Some && end == through),
))]
pub(crate) fn retains_root(held_until: Option<i64>, end: u64, through: u64) -> bool {
    held_until.is_some() && end == through
}
