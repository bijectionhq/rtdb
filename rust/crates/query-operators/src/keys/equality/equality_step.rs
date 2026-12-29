//! The rounds of the hash by which a table of keys finds its rows, and what a node of a key holds.
//!
//! `verification/verus/w17_c05_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a node of a key holds.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Holds {
    /// An entry of a map with its key and value, or a field with its name and value.
    Pair,
    /// A name, or a value without members.
    Nothing,
    /// The members of a collection.
    Members(usize),
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn members(holds: Holds) -> usize {
    match holds {
        Holds::Pair => 2,
        Holds::Nothing => 0,
        Holds::Members(count) => count,
    }
}

/// A cell before it goes into the hash of its key.
pub open spec fn scrambled(cell: u32) -> u32 { cell.wrapping_mul(0xcc9e_2d51u32).rotate_left(15) }

pub open spec fn round(hash: u32) -> u32 {
    hash.rotate_left(13).wrapping_mul(5u32).wrapping_add(0xe654_6b64u32)
}

/// A row mixes the full signed cell word, including its high bit.
pub open spec fn row_cell(hash: u32, cell: i32) -> u32 {
    let word = if cell >= 0 { cell as u32 } else { (cell as int + 0x1_0000_0000) as u32 };
    round(hash ^ scrambled(word).wrapping_mul(0x1b87_3593u32))
}

/// One byte of FNV-1a.
pub(crate) open spec fn fnv(state: u32, byte: u8) -> u32 { (state ^ (byte as u32)).wrapping_mul(0x0100_0193u32) }

/// FNV-1a over the first `count` bytes.
#[verifier::opaque]
pub(crate) open spec fn fnv_of(state: u32, bytes: Seq<u8>, count: int) -> u32
    decreases count,
{
    if count <= 0 { state } else { fnv(fnv_of(state, bytes, count - 1), bytes[count - 1]) }
}
}

/// The scrambled bits of a cell.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == scrambled(cell)))]
pub(crate) fn scramble(cell: u32) -> u32 {
    cell.wrapping_mul(0xcc9e_2d51u32).rotate_left(15)
}

/// The last step of taking in a cell.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == round(hash)))]
pub(crate) fn stir(hash: u32) -> u32 {
    hash.rotate_left(13).wrapping_mul(5u32).wrapping_add(0xe654_6b64u32)
}

/// The hash of a key after one more cell.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == round(hash ^ scrambled(cell))))]
pub(crate) fn with_cell(hash: u32, cell: u32) -> u32 {
    stir(hash ^ scramble(cell))
}

/// Fold a cell into a row. The second multiplier distinguishes this step from the unordered member mixer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == row_cell(hash, cell)))]
pub fn combine_cell_hash(hash: u32, cell: i32) -> u32 {
    let wide = cell as i64;
    let word = if wide < 0 { (wide + 0x1_0000_0000) as u32 } else { wide as u32 };
    stir(hash ^ scramble(word).wrapping_mul(0x1b87_3593))
}

/// The state of FNV-1a after one more byte.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == fnv(state, byte)))]
pub(crate) fn with_byte(state: u32, byte: u8) -> u32 {
    (state ^ (byte as u32)).wrapping_mul(0x0100_0193u32)
}

/// The state of FNV-1a after more bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == fnv_of(state, bytes@, bytes@.len() as int)))]
pub(crate) fn with_bytes(state: u32, bytes: &[u8]) -> u32 {
    let mut held = state;
    let mut at = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! { assert(fnv_of(state, bytes@, 0) == state) by { reveal(fnv_of); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= bytes@.len(), held == fnv_of(state, bytes@, at as int),
        decreases bytes@.len() - at,
    ))]
    while at < bytes.len() {
        held = with_byte(held, bytes[at]);
        at += 1;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(fnv_of(state, bytes@, at as int) == fnv(fnv_of(state, bytes@, at - 1), bytes@[at - 1])) by {
                reveal(fnv_of);
            }
        }
    }
    held
}

/// The hash of a truth value. An absent cell hashes to 0, so both differ from it and from each other.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if truth { 17u32 } else { 19u32 },
))]
pub(crate) fn truth_hash(truth: bool) -> u32 {
    if truth { 17 } else { 19 }
}

/// Hash wide counts and seconds by the signed low word, even across a sign change.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as u64 == count as u64,
    (out < 0) <==> count as u64 >= 0x8000_0000_0000_0000u64,
))]
pub(crate) fn signed_count(count: i128) -> i64 {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert((count as i64) as u64 == count as u64) by (bit_vector);
        assert(((count as i64) < 0i64) == ((count as u64) >= 0x8000_0000_0000_0000u64)) by (bit_vector);
    }
    count as i64
}

/// Only a successfully parsed URI contributes its normalized hash.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match parsed { Ok(word) => out == word, Err(_) => out == 0 },
))]
pub(crate) fn uri_word<E>(parsed: Result<u32, E>) -> u32 {
    match parsed { Ok(word) => word, Err(_) => 0 }
}

/// The hash of a local time that its zone skips, which is another one than that of the instant it resolves to.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == placed ^ 0x5a1f_93d7u32,
))]
pub(crate) fn skipped_hash(placed: u32) -> u32 {
    placed ^ 0x5a1f_93d7u32
}

/// How many members a node has.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == members(holds)))]
pub(crate) fn member_count(holds: Holds) -> usize {
    match holds {
        Holds::Pair => 2,
        Holds::Nothing => 0,
        Holds::Members(count) => count,
    }
}

/// Whether the member of a pair is its first one, the key of an entry or the name of a field.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> at == 0))]
pub(crate) fn is_first(at: usize) -> bool {
    at == 0
}

/// A map entry and a record field fold their key or name before their value.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if at == 0 { first } else { second },
))]
// lean-link: member_hash = RTDB.Query.KeyHash.pairAt
pub(crate) fn pair_at<T>(at: usize, first: T, second: T) -> T {
    if is_first(at) { first } else { second }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn row_cells_keep_the_sign_bit_and_the_running_hash() {
        assert_eq!(combine_cell_hash(0, 0), 0xe654_6b64);
        assert_eq!(combine_cell_hash(0, -1), 0x145e_e0d5);
        assert_eq!(combine_cell_hash(0xdead_beef, i32::MIN), 0xd5a9_d7c1);
        assert_eq!(combine_cell_hash(u32::MAX, i32::MAX), 0xc04a_158d);
    }
}
