//! The trie path that the cells of a range share, two bits a level from the most significant.
//!
//! `verification/verus/w25_c07_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The base-four digit of `cell` at `level`.
pub open spec fn digit(cell: u64, level: int) -> u64 { (cell >> ((62 - 2 * level) as u64)) & 3u64 }

/// Both cells lie under one path of `levels` digits.
pub open spec fn together(first: u64, last: u64, levels: int) -> bool {
    forall|j: int| 0 <= j < levels ==> #[trigger] digit(first, j) == digit(last, j)
}

/// Both paths start with the same `length` digits.
pub open spec fn same_start(left: Seq<u8>, right: Seq<u8>, length: int) -> bool {
    forall|j: int| 0 <= j < length ==> #[trigger] left[j] == right[j]
}

}

/// The last cell of `[first, end)`, unless the range holds none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires end <= 18_446_744_073_709_551_616,
    ensures
        out matches Some(last) ==> last + 1 == end && first <= last,
        out is None <==> end <= first,
))]
pub(super) fn last_cell(first: u64, end: u128) -> Option<u64> {
    if end <= first as u128 { None } else { Some((end - 1) as u64) }
}

/// How deep the path of a range may go: a cell has eight bytes, and the prefix of a place has four.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if by_cells { 32u32 } else { 16u32 }))]
pub(super) fn path_levels(by_cells: bool) -> u32 {
    if by_cells { 32 } else { 16 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires level < 32,
    ensures out as u64 == digit(cell, level as int), out < 4,
))]
pub(super) fn digit_at(cell: u64, level: u32) -> u8 {
    let shift: u64 = 62 - 2 * level as u64;
    #[cfg(verus_keep_ghost)]
    proof! { assert(((cell >> shift) & 3u64) < 4u64) by (bit_vector); }
    ((cell >> shift) & 3u64) as u8
}

/// How many of the first `levels` digits `first` and `last` share before they part.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires levels <= 32,
    ensures
        out <= levels,
        together(first, last, out as int),
        out < levels ==> digit(first, out as int) != digit(last, out as int),
))]
pub(super) fn shared_levels(first: u64, last: u64, levels: u32) -> u32 {
    let mut level = 0u32;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            level <= levels,
            levels <= 32,
            together(first, last, level as int),
        decreases levels - level,
    ))]
    while level < levels {
        if digit_at(first, level) != digit_at(last, level) {
            return level;
        }
        level += 1;
    }
    level
}

/// How many digits two paths share before they part or one of them ends.
#[allow(clippy::indexing_slicing, reason = "The loop stops at the end of the shorter path.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= left@.len(),
        out <= right@.len(),
        same_start(left@, right@, out as int),
        out < left@.len() && out < right@.len() ==> left@[out as int] != right@[out as int],
))]
pub(super) fn shared_path(left: &[u8], right: &[u8]) -> usize {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= left@.len(),
            at <= right@.len(),
            same_start(left@, right@, at as int),
        decreases left@.len() - at,
    ))]
    while at < left.len() && at < right.len() {
        if left[at] != right[at] {
            return at;
        }
        at += 1;
    }
    at
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_path_ends_where_its_bounds_part() {
    assert_eq!(last_cell(0, 0), None);
    assert_eq!(last_cell(7, 7), None);
    assert_eq!(last_cell(7, 8), Some(7));
    assert_eq!(last_cell(u64::MAX, 1 << 64), Some(u64::MAX));
    assert_eq!((digit_at(0x1b << 56, 1), digit_at(0x1b << 56, 3), digit_at(2, 31)), (1, 3, 2));
    assert_eq!(shared_levels(0, 1, path_levels(true)), 31);
    assert_eq!(shared_levels(0, 1, path_levels(false)), 16);
    assert_eq!(shared_levels(0, u64::MAX, path_levels(true)), 0);
    assert_eq!(shared_path(&[1, 0, 2], &[1, 0]), 2);
    assert_eq!(shared_path(&[1, 0], &[1, 3, 0]), 1);
    assert_eq!(shared_path(&[], &[1]), 0);
}
