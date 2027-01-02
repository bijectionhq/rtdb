//! The shape of a census tree. Its writers cut a page by it and its readers admit a page by it, so no reader refuses a page
//! for a shape that a writer gave it.
//! Take the row IID followed by the table IID, high nibble first in each byte. Sixteen children per branch keep a split
//! from turning a leaf into hundreds of tiny objects. Both kinds of census snapshot use this same path.

#![allow(unexpected_cfgs)]

use super::walk::KEY_BYTES;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The slot budget of a leaf containing more than one row.
pub(super) open spec fn most() -> int { 8_192 }

pub(super) open spec fn key(iid: [u8; 16], table: [u8; 16]) -> Seq<u8> {
    let source = iid@ + table@;
    Seq::new(KEY_BYTES as nat, |d: int|
        if d % 2 == 0 { (source[d / 2] as int / 16) as u8 } else { (source[d / 2] as int % 16) as u8 })
}

pub(super) open spec fn under(key: Seq<u8>, path: Seq<u8>) -> bool {
    path.len() <= key.len() && forall|d: int| 0 <= d < path.len() ==> path[d] == #[trigger] key[d]
}

}

// Allow a full extra radix digit of compact rows before splitting a page into sixteen durable objects.
const LEAF_SLOTS: usize = 8_192;

/// Charge a slot per row and per future change. A single timeline is indivisible.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (rows > 1 && rows as int + changes as int > most()),
))]
pub(super) fn splits(rows: usize, changes: usize) -> bool {
    rows > 1 && (rows > LEAF_SLOTS || changes > LEAF_SLOTS - rows)
}

/// Whether a leaf can hold these rows and their scheduled changes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (rows == 1 || (rows > 1 && rows as int + changes as int <= most())),
))]
pub(super) fn is_leaf(rows: usize, changes: usize) -> bool { rows > 0 && !splits(rows, changes) }

/// Whether a branch at this depth can have this many children.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (0 < children <= 16 && depth < KEY_BYTES)))]
pub(super) fn is_branch(children: usize, depth: usize) -> bool { children > 0 && children <= 16 && depth < KEY_BYTES as usize }

/// A branch label stores one hexadecimal digit in a byte.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (label < 16)))]
pub(super) fn is_label(label: u8) -> bool { label < 16 }

/// The byte that a branch at `depth` cuts the row by.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires depth < KEY_BYTES,
    ensures out == key(iid, table)[depth as int],
))]
pub(super) fn byte_at(iid: [u8; 16], table: [u8; 16], depth: usize) -> u8 {
    let at = depth / 2;
    let byte = if at < 16 { iid[at] } else { table[at - 16] };
    if depth % 2 == 0 { byte / 16 } else { byte % 16 }
}

/// Whether the row belongs to the page that the branch bytes `path` lead to.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == under(key(iid, table), path@)))]
pub(super) fn is_under(iid: [u8; 16], table: [u8; 16], path: &[u8]) -> bool {
    if path.len() > KEY_BYTES as usize { return false; }
    let mut depth = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            depth <= path.len() <= KEY_BYTES,
            forall|d: int| 0 <= d < depth ==> path@[d] == #[trigger] key(iid, table)[d],
        decreases path.len() - depth,
    ))]
    while depth < path.len() {
        if byte_at(iid, table, depth) != path[depth] { return false; }
        depth += 1;
    }
    true
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_page_is_a_leaf_or_is_cut() {
        assert!(!is_leaf(0, 0) && !splits(0, 0));
        for (rows, changes) in [(1, usize::MAX), (2, 8_190), (8_192, 0)] {
            assert!(is_leaf(rows, changes) && !splits(rows, changes));
        }
        for (rows, changes) in [(2, 8_191), (8_192, 1), (8_193, 0), (usize::MAX, usize::MAX)] {
            assert!(!is_leaf(rows, changes) && splits(rows, changes));
        }
    }

    #[test]
    fn a_branch_has_at_most_sixteen_children_and_a_digit_to_cut_by() {
        assert!(is_branch(1, 0) && is_branch(16, 63));
        assert!(!is_branch(0, 0) && !is_branch(1, 64) && !is_branch(17, 0));
        assert!(is_label(0) && is_label(15) && !is_label(16) && !is_label(255));
    }

    #[test]
    fn a_row_lies_under_the_digits_of_its_row_and_then_of_its_table() {
        let iid = std::array::from_fn(|i| (i as u8) * 17);
        let table = std::array::from_fn(|i| 255 - (i as u8) * 13);
        let key: Vec<_> = iid.into_iter().chain(table).flat_map(|byte| [byte >> 4, byte & 15]).collect();
        for depth in 0..key.len() {
            assert_eq!(byte_at(iid, table, depth), key[depth]);
            assert!(is_under(iid, table, &key[..depth]));
            let mut other = key[..=depth].to_vec();
            other[depth] ^= 1;
            assert!(!is_under(iid, table, &other));
        }
        assert!(is_under(iid, table, &key));
        assert!(!is_under(iid, table, &[key, vec![0]].concat()));
    }
}
