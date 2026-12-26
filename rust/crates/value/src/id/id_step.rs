//! How the text of a keyword and of a table name is spelled, and the words of a statistics seed.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn free_of(bytes: Seq<u8>, mark: u8) -> bool {
    forall|i: int| 0 <= i < bytes.len() ==> #[trigger] bytes[i] != mark
}

/// No two places of `bytes` hold `mark`.
pub(crate) open spec fn sparse(bytes: Seq<u8>, mark: u8) -> bool {
    forall|i: int, j: int| 0 <= i < j < bytes.len() && #[trigger] bytes[i] == mark ==> #[trigger] bytes[j] != mark
}
}

/// Where the name of a keyword begins: behind its leading colon, if it has one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <= spelling@.len(),
    out == 1 <==> spelling@.len() > 0 && spelling@[0] == 58,
    out <= 1,
))]
pub(super) fn name_start(spelling: &[u8]) -> usize {
    if spelling.len() > 0 && spelling[0] == 58 { 1 } else { 0 }
}

/// Whether a keyword's name can be written: it is not empty, has no second colon in front and no white space.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> name@.len() > 0 && name@[0] != 58 && !spaced,
))]
pub(super) fn keyword_spelled(name: &[u8], spaced: bool) -> bool {
    name.len() > 0 && name[0] != 58 && !spaced
}

/// Whether `bytes` hold `mark` once or not at all.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> sparse(bytes@, mark)))]
pub(super) fn at_most_once(bytes: &[u8], mark: u8) -> bool {
    let mut found: Option<usize> = None;
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= bytes@.len(),
            found is None ==> forall|i: int| 0 <= i < at ==> #[trigger] bytes@[i] != mark,
            found matches Some(first) ==> first < at && bytes@[first as int] == mark
                && forall|i: int| 0 <= i < at && i != first ==> #[trigger] bytes@[i] != mark,
        decreases bytes@.len() - at,
    ))]
    while at < bytes.len() {
        if bytes[at] == mark {
            if found.is_some() {
                #[cfg(verus_keep_ghost)]
                proof! { assert(bytes@[found->0 as int] == mark && bytes@[at as int] == mark && found->0 < at); }
                return false;
            }
            found = Some(at);
        }
        at += 1;
    }
    true
}

/// Whether one side of a table name can stand: it is not empty and does not hold `mark`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> bytes@.len() > 0 && free_of(bytes@, mark)))]
pub(super) fn part_spelled(bytes: &[u8], mark: u8) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= bytes@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] bytes@[i] != mark,
        decreases bytes@.len() - at,
    ))]
    while at < bytes.len() {
        if bytes[at] == mark {
            return false;
        }
        at += 1;
    }
    bytes.len() > 0
}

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

/// The sixteen bytes of a UUID, where there are exactly so many.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> bytes@.len() == 16,
    out matches Some(uuid) ==> uuid@ == bytes@,
))]
pub(super) fn uuid_bytes(bytes: &[u8]) -> Option<[u8; 16]> {
    if bytes.len() != 16 {
        return None;
    }
    let uuid = [
        bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
        bytes[8], bytes[9], bytes[10], bytes[11], bytes[12], bytes[13], bytes[14], bytes[15],
    ];
    #[cfg(verus_keep_ghost)]
    proof! { assert(uuid@ =~= bytes@); }
    Some(uuid)
}
