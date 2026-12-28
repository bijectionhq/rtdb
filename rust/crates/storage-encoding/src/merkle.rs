//! The Merkle trees a home Mark's fold commits to (R79 §3.1), and the contiguous range proofs a certificate opens them
//! with (R79 §3.3).
//!
//! **One tree shape.** Every tree is the RFC 6962 Merkle tree of a leaf list: a leaf is `SHA-256(0x00 ‖ domain ‖ bytes)`, a
//! node `SHA-256(0x01 ‖ left ‖ right)`, the left subtree of `n > 1` leaves holds the largest power of two below `n`, and the
//! empty tree's root is `SHA-256("")`. Every root is committed with its size ([`TreeRoot`]), so a proof's indices fix
//! adjacency and the edges of the list.
//!
//! **Range proofs.** A [`RangeProof`] proves the leaves at indices `[first, first + n)` of a tree of committed size: the
//! verifier recomputes the root from those leaves and the hashes of the maximal subtrees that lie wholly before
//! (`left`) or wholly after (`right`) the range, in the depth-first order of the tree. A range that covers the whole tree
//! ships no hash; a single leaf's inclusion is a range of one. Nothing here reads a clock, a key or tenant bytes.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod stored;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod shape;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod opening;

use rtdb_value::codec::{CanonicalCodec as _, image};
use sha2::{Digest as _, Sha256};
use shape::split;

/// A 32-byte SHA-256 digest.
pub type Hash = [u8; 32];

/// A leaf of a tree whose leaves are encoded under `domain`.
pub fn leaf_hash(domain: &[u8], bytes: &[u8]) -> Hash {
    let mut hash = Sha256::new();
    hash.update([0x00]);
    hash.update(domain);
    hash.update(bytes);
    hash.finalize().into()
}

/// The node over two subtrees.
pub fn node_hash(left: &Hash, right: &Hash) -> Hash {
    let mut hash = Sha256::new();
    hash.update([0x01]);
    hash.update(left);
    hash.update(right);
    hash.finalize().into()
}

/// The root of the empty tree.
pub fn empty_root() -> Hash {
    Sha256::digest(b"").into()
}

/// The RFC 6962 root of `leaves`.
pub fn root(leaves: &[Hash]) -> Hash {
    match leaves {
        [] => empty_root(),
        [leaf] => *leaf,
        _ => {
            let (left, right) = leaves.split_at(split(leaves.len() as u64) as usize);
            node_hash(&root(left), &root(right))
        }
    }
}

pub use opening::MAX_LEAVES;
pub use stored::TreeRoot;

impl Default for TreeRoot {
    fn default() -> Self { Self::empty() }
}

impl TreeRoot {
    /// The empty tree.
    pub fn empty() -> Self {
        Self { root: empty_root(), size: 0 }
    }

    /// The tree of `leaves`, in order.
    pub fn of(leaves: &[Hash]) -> Self {
        Self { root: root(leaves), size: leaves.len() as u64 }
    }

    /// `root ‖ size`, 40 bytes.
    pub fn encode_into(&self, bytes: &mut Vec<u8>) {
        bytes.extend(image(self));
    }

    /// Reads [`Self::encode_into`]'s 40 bytes off the front of `bytes`.
    pub fn take(bytes: &mut &[u8]) -> Option<Self> {
        let (tree, rest) = Self::restore(bytes).ok()?;
        if !crate::merkle_bounds::tree_root_valid(tree.size, MAX_LEAVES, tree.root == empty_root()) {
            return None;
        }
        *bytes = rest;
        Some(tree)
    }
}

/// A proof that a run of leaves lies at indices `[first, first + n)` of a tree (R79 §3.3 `RangeProof`), the leaves
/// themselves carried beside it.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RangeProof {
    pub first: u64,
    /// The roots of the maximal subtrees wholly before `first`, in depth-first order.
    pub left: Vec<Hash>,
    /// The roots of the maximal subtrees wholly after the run, in depth-first order.
    pub right: Vec<Hash>,
}

impl RangeProof {
    /// The proof of the `n` leaves from `first` of `leaves`; `None` for an empty run or one that reaches past the end.
    pub fn prove(leaves: &[Hash], first: u64, n: u64) -> Option<Self> {
        let size = leaves.len() as u64;
        let end = crate::merkle_bounds::range_proof_end(first, n, size)?;
        let mut proof = Self { first, left: Vec::new(), right: Vec::new() };
        collect(leaves, 0, first, end, &mut proof);
        Some(proof)
    }

    /// Whether `run`, the hashes of consecutive leaves from [`Self::first`], lies in the tree `tree`: the recomputed root
    /// is `tree.root`, and every hash of the proof is used.
    pub fn verifies(&self, run: &[Hash], tree: &TreeRoot) -> bool {
        opening::opens(self.first, &self.left, &self.right, run, tree.size, &tree.root, &|left, right| node_hash(&left, &right))
    }

    /// The index just past the run of `n` leaves this proof opens.
    pub fn end(&self, n: usize) -> Option<u64> { crate::merkle_bounds::merkle_run_end(self.first, n) }
}

/// Adds the hashes that a proof of `[first, end)` takes from the subtree of `leaves`, whose first leaf has index `lo`.
fn collect(leaves: &[Hash], lo: u64, first: u64, end: u64, proof: &mut RangeProof) {
    let hi = lo + leaves.len() as u64;
    match opening::subtree(lo, hi, first, end) {
        opening::Subtree::Left => proof.left.push(root(leaves)),
        opening::Subtree::Right => proof.right.push(root(leaves)),
        opening::Subtree::Leaf => {}
        opening::Subtree::Children => {
            let at = split(hi - lo);
            let (left, right) = leaves.split_at(at as usize);
            collect(left, lo, first, end, proof);
            collect(right, lo + at, first, end, proof);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn leaves(n: u64) -> Vec<Hash> {
        (0..n).map(|i| leaf_hash(b"test", &i.to_be_bytes())).collect()
    }

    #[test]
    fn every_contiguous_run_of_every_tree_proves_and_verifies() {
        for size in 1..=19 {
            let all = leaves(size);
            let tree = TreeRoot::of(&all);
            for first in 0..size {
                for n in 1..=size - first {
                    let proof = RangeProof::prove(&all, first, n).unwrap();
                    let run = &all[first as usize..(first + n) as usize];
                    assert!(proof.verifies(run, &tree), "{size} {first} {n}");
                    if first == 0 && n == size {
                        assert!(proof.left.is_empty() && proof.right.is_empty(), "a full window ships every leaf and no hash");
                    }
                }
            }
        }
    }

    #[test]
    fn a_run_moved_shortened_altered_or_padded_does_not_verify() {
        let all = leaves(11);
        let tree = TreeRoot::of(&all);
        let proof = RangeProof::prove(&all, 3, 4).unwrap();
        let run = &all[3..7];
        assert!(proof.verifies(run, &tree));
        assert!(!RangeProof { first: 4, ..proof.clone() }.verifies(run, &tree), "another index");
        assert!(!proof.verifies(&all[3..6], &tree), "a leaf dropped from the run");
        let mut altered = run.to_vec();
        altered[1][0] ^= 1;
        assert!(!proof.verifies(&altered, &tree), "an altered leaf");
        let mut padded = proof.clone();
        padded.right.push([9; 32]);
        assert!(!padded.verifies(run, &tree), "an unused hash");
        assert!(!proof.verifies(run, &TreeRoot::of(&leaves(12))), "another tree size");
        assert!(!proof.verifies(&[], &tree), "an empty run");
        assert_eq!(RangeProof::prove(&all, 10, 2), None, "past the end");
    }

    #[test]
    fn a_tree_root_round_trips_and_an_empty_tree_has_one_root() {
        let tree = TreeRoot::of(&leaves(5));
        let mut bytes = Vec::new();
        tree.encode_into(&mut bytes);
        assert_eq!(bytes, [&tree.root[..], &5u64.to_be_bytes()].concat());
        let mut cursor = bytes.as_slice();
        assert_eq!(TreeRoot::take(&mut cursor), Some(tree));
        assert!(cursor.is_empty());
        let mut forged = Vec::new();
        TreeRoot { root: [1; 32], size: 0 }.encode_into(&mut forged);
        assert_eq!(TreeRoot::take(&mut forged.as_slice()), None);
    }
}
