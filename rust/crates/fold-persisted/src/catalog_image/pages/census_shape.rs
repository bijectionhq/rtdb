//! The shape of a census tree. Its writers cut a page by it and its readers admit a page by it, so no reader refuses a page
//! for a shape that a writer gave it.
//! A row's key is the 16 bytes of its row and then the 16 bytes of its table, and a branch at depth `d` cuts by byte `d`.

#![allow(unexpected_cfgs)]

use super::walk::KEY_BYTES;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The most rows that one leaf holds.
pub(super) open spec fn most() -> int { 64 }

pub(super) open spec fn key(iid: [u8; 16], table: [u8; 16]) -> Seq<u8> { iid@ + table@ }

pub(super) open spec fn under(key: Seq<u8>, path: Seq<u8>) -> bool {
    path.len() <= key.len() && forall|d: int| 0 <= d < path.len() ==> path[d] == #[trigger] key[d]
}

}

/// Whether a writer cuts `rows` rows into a branch rather than write them as one leaf.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (rows > most())))]
pub(super) fn splits(rows: usize) -> bool { rows > 64 }

/// Whether a leaf can hold `rows` rows. A leaf without a row is never written.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (0 < rows <= most())))]
pub(super) fn is_leaf(rows: usize) -> bool { rows > 0 && !splits(rows) }

/// Whether a branch at `depth` can have `children` children.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (children > 0 && depth < KEY_BYTES)))]
pub(super) fn is_branch(children: usize, depth: usize) -> bool { children > 0 && depth < KEY_BYTES as usize }

/// The byte that a branch at `depth` cuts the row by.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires depth < KEY_BYTES,
    ensures out == key(iid, table)[depth as int],
))]
pub(super) fn byte_at(iid: [u8; 16], table: [u8; 16], depth: usize) -> u8 {
    if depth < 16 { iid[depth] } else { table[depth - 16] }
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
        assert!(!is_leaf(0) && !splits(0));
        for rows in [1, 64] { assert!(is_leaf(rows) && !splits(rows)); }
        assert!(!is_leaf(65) && splits(65));
    }

    #[test]
    fn a_branch_has_a_child_and_a_byte_to_cut_by() {
        assert!(is_branch(1, 0) && is_branch(256, 31));
        assert!(!is_branch(0, 0) && !is_branch(1, 32));
    }

    #[test]
    fn a_row_lies_under_the_bytes_of_its_row_and_then_of_its_table() {
        let (iid, table) = (std::array::from_fn(|i| i as u8), std::array::from_fn(|i| 16 + i as u8));
        let key: Vec<u8> = (0..32).collect();
        for depth in 0..32 {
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
