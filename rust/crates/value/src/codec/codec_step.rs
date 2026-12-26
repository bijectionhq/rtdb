//! The words that the codecs of the primitive values write and read.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn truth(value: bool) -> u8 { if value { 1u8 } else { 0u8 } }

pub open spec fn upper(n: u128) -> u64 { (n >> 64u128) as u64 }

pub open spec fn both(high: u64, low: u64) -> u128 { ((high as u128) << 64u128) | low as u128 }

pub open spec fn two_bytes(a: u8, b: u8) -> u16 { ((a as u16) << 8u16) | b as u16 }
}

/// Whether `length` bytes hold a field of `width`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> width <= length,
))]
pub(super) fn holds(length: usize, width: usize) -> bool {
    length >= width
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == truth(value),
))]
pub(super) fn truth_tag(value: bool) -> u8 {
    if value { 1 } else { 0 }
}

/// The more significant byte.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (n >> 8u16) as u8,
))]
pub(super) fn first_byte(n: u16) -> u8 {
    (n >> 8u16) as u8
}

/// The less significant byte.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == n as u8,
))]
pub(super) fn last_byte(n: u16) -> u8 {
    n as u8
}

/// The number whose bytes are `a` and `b`, the most significant first.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == two_bytes(a, b),
))]
pub(super) fn quarter_of(a: u8, b: u8) -> u16 {
    ((a as u16) << 8u16) | b as u16
}

/// The word that is written first.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == upper(n),
))]
pub(super) fn high_word(n: u128) -> u64 {
    (n >> 64u128) as u64
}

/// The word that is written last.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == n as u64,
))]
pub(super) fn low_word(n: u128) -> u64 {
    n as u64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == both(high, low),
))]
pub(super) fn joined(high: u64, low: u64) -> u128 {
    ((high as u128) << 64u128) | low as u128
}

/// The two's complement of `n`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == n as u64,
))]
pub(super) fn unsigned(n: i64) -> u64 {
    n as u64
}

/// The number whose two's complement is `n`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == n as i64,
))]
pub(super) fn signed(n: u64) -> i64 {
    n as i64
}
