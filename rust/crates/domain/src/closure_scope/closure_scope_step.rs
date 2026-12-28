//! Where a closure scope keeps the prefix of a unit, and what a mark in one of its words says.
//!
//! `verification/verus/w38_c06_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The prefix that the place `at` stands for: a row, a word of the row and a bit of the word.
pub(super) open spec fn prefix_at(at: (usize, usize, u64)) -> int { at.0 * 2048 + at.1 * 64 + at.2 }

/// Whether the bit `bit` of `word` is set.
pub(super) open spec fn holds(word: u64, bit: u64) -> bool { word & (1u64 << bit) != 0u64 }

/// The word with the bit `bit` set and every other bit as it was.
pub(super) open spec fn with_bit(word: u64, bit: u64) -> u64 { word | (1u64 << bit) }

}

/// The prefix of a unit: its first two bytes, the more significant one first.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == high * 256 + low))]
pub(super) fn prefix_of(high: u8, low: u8) -> u16 {
    high as u16 * 256 + low as u16
}

/// The row, the word and the bit of a prefix. Every place is in bounds, and no two prefixes share one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 < 32, out.1 < 32, out.2 < 64,
    prefix_at(out) == prefix,
))]
pub(super) fn place_of(prefix: u16) -> (usize, usize, u64) {
    let words = prefix / 64;
    ((words / 32) as usize, (words % 32) as usize, (prefix % 64) as u64)
}

/// The word after the unit at `bit` is added.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires bit < 64,
    ensures out == with_bit(word, bit),
))]
pub(super) fn marked(word: u64, bit: u64) -> u64 {
    word | (1u64 << bit)
}

/// Whether some unit was added at `bit`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires bit < 64,
    ensures out <==> holds(word, bit),
))]
pub(super) fn is_marked(word: u64, bit: u64) -> bool {
    word & (1u64 << bit) != 0
}
