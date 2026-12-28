//! Statistics seed words and row key equality.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Eight bytes of a seed, from `at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires at <= 24,
    ensures out@ == seed@.subrange(at as int, at + 8),
))]
pub(super) fn seed_word(seed: &[u8; 32], at: usize) -> [u8; 8] {
    let word = [
        seed[at], seed[at + 1], seed[at + 2], seed[at + 3], seed[at + 4], seed[at + 5], seed[at + 6], seed[at + 7],
    ];
    #[cfg(verus_keep_ghost)]
    proof! { assert(word@ =~= seed@.subrange(at as int, at + 8)); }
    word
}

/// Four bytes of a seed, from `at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires at <= 28,
    ensures out@ == seed@.subrange(at as int, at + 4),
))]
pub(super) fn seed_half(seed: &[u8; 32], at: usize) -> [u8; 4] {
    let half = [seed[at], seed[at + 1], seed[at + 2], seed[at + 3]];
    #[cfg(verus_keep_ghost)]
    proof! { assert(half@ =~= seed@.subrange(at as int, at + 4)); }
    half
}

/// The low word of a hash, which is what a sketch registers.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == hash as int % 0x1_0000_0000))]
pub(super) fn low_word(hash: u64) -> u32 {
    (hash % 0x1_0000_0000) as u32
}

/// Whether two keyings give every row one id: one table, under one instance or one key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!same_table || (!same_instance && !same_key))))]
pub(super) fn keys_alike(same_table: bool, same_instance: bool, same_key: bool) -> bool {
    same_table && (same_instance || same_key)
}
