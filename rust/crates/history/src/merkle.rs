//! The Merkle trees a home Mark's fold commits to (R79 §3.1), and the contiguous range proofs a certificate opens them
//! with (R79 §3.3).
//!
//! **One tree shape.** Every tree is the RFC 6962 Merkle tree of a leaf list: a leaf is `SHA-256(0x00 ‖ domain ‖ bytes)`, a
//! node `SHA-256(0x01 ‖ left ‖ right)`, the left subtree of `n > 1` leaves holds the largest power of two below `n`, and the
//! empty tree's root is `SHA-256("")`. Every root is committed with its size ([`TreeRoot`]), so a proof's indices fix
//! adjacency and the edges of the list.
//!
//! **Append.** The placement trail is appended to one leaf at a time; [`Peaks`] keeps its perfect subtrees, largest first,
//! and their right-to-left fold is the RFC 6962 root of the whole list, so the trail and the sorted trees share one
//! verifier.
//!
//! **Range proofs.** A [`RangeProof`] proves the leaves at indices `[first, first + n)` of a tree of committed size: the
//! verifier recomputes the root from those leaves and the hashes of the maximal subtrees that lie wholly before
//! (`left`) or wholly after (`right`) the range, in the depth-first order of the tree. A range that covers the whole tree
//! ships no hash; a single leaf's inclusion is a range of one. Nothing here reads a clock, a key or tenant bytes.

use std::sync::Arc;

use sha2::{Digest as _, Sha256};

/// A 32-byte SHA-256 digest.
pub type Hash = [u8; 32];

/// The most leaves a tree may hold, so a size and every index fit the encodings that carry them.
pub const MAX_LEAVES: u64 = 1 << 48;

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

/// The size of the left subtree of a tree of `n > 1` leaves: the largest power of two below `n`.
fn split(n: u64) -> u64 {
    debug_assert!(n > 1);
    1 << (63 - (n - 1).leading_zeros())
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

/// A tree's root with the number of leaves under it: what a fold commits to for every tree.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct TreeRoot {
    pub root: Hash,
    pub size: u64,
}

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
        bytes.extend(self.root);
        bytes.extend(self.size.to_be_bytes());
    }

    /// Reads [`Self::encode_into`]'s 40 bytes off the front of `bytes`.
    pub fn take(bytes: &mut &[u8]) -> Option<Self> {
        let (root, rest) = bytes.split_first_chunk::<32>()?;
        let (size, rest) = rest.split_first_chunk::<8>()?;
        let size = u64::from_be_bytes(*size);
        if size > MAX_LEAVES || (size == 0 && *root != empty_root()) {
            return None;
        }
        *bytes = rest;
        Some(Self { root: *root, size })
    }
}

/// A shared RFC 6962 tree of already-hashed leaves.
/// Replacing a leaf or appending one copies only its path from the root.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MerkleTree {
    root: Option<Arc<Node>>,
    size: u64,
}

#[derive(Debug, PartialEq, Eq)]
struct Node {
    hash: Hash,
    children: Option<(Arc<Node>, Arc<Node>)>,
}

impl Node {
    fn leaf(hash: Hash) -> Arc<Self> { Arc::new(Self { hash, children: None }) }

    fn branch(left: Arc<Self>, right: Arc<Self>) -> Arc<Self> {
        Arc::new(Self { hash: node_hash(&left.hash, &right.hash), children: Some((left, right)) })
    }

    fn build(leaves: &[Hash]) -> Arc<Self> {
        if let [leaf] = leaves {
            return Self::leaf(*leaf);
        }
        let (left, right) = leaves.split_at(split(leaves.len() as u64) as usize);
        Self::branch(Self::build(left), Self::build(right))
    }

    fn edit(node: &Arc<Self>, size: u64, index: u64, hash: Hash) -> Arc<Self> {
        if index == size && size.is_power_of_two() {
            return Self::branch(Arc::clone(node), Self::leaf(hash));
        }
        // Only the tree of one leaf is a node without children.
        let Some((left, right)) = &node.children else { return Self::leaf(hash) };
        let at = split(size);
        if index < at {
            Self::branch(Self::edit(left, at, index, hash), Arc::clone(right))
        } else {
            Self::branch(Arc::clone(left), Self::edit(right, size - at, index - at, hash))
        }
    }

    fn collect(&self, lo: u64, hi: u64, end: u64, proof: &mut RangeProof) {
        if hi <= proof.first {
            proof.left.push(self.hash);
        } else if lo >= end {
            proof.right.push(self.hash);
        } else if let Some((left, right)) = &self.children {
            let mid = lo + split(hi - lo);
            left.collect(lo, mid, end, proof);
            right.collect(mid, hi, end, proof);
        }
    }
}

impl MerkleTree {
    pub fn of(leaves: &[Hash]) -> Self {
        Self { root: (!leaves.is_empty()).then(|| Node::build(leaves)), size: leaves.len() as u64 }
    }

    #[cfg(test)]
    pub fn tree_root(&self) -> TreeRoot {
        TreeRoot { root: self.root.as_ref().map_or_else(empty_root, |root| root.hash), size: self.size }
    }

    /// Replaces `index`, or appends when `index` is the current size.
    pub fn edit(&mut self, index: u64, hash: Hash) {
        assert!(index <= self.size && index < MAX_LEAVES);
        self.root = Some(match &self.root {
            Some(root) => Node::edit(root, self.size, index, hash),
            None => Node::leaf(hash),
        });
        self.size += u64::from(index == self.size);
    }

    pub fn prove(&self, first: u64, count: u64) -> Option<RangeProof> {
        let end = first.checked_add(count)?;
        if count == 0 || end > self.size {
            return None;
        }
        let mut proof = RangeProof { first, ..RangeProof::default() };
        self.root.as_ref()?.collect(0, self.size, end, &mut proof);
        Some(proof)
    }
}

/// An append-only tree's perfect subtrees, largest first (R79 §3.1, the placement trail): `peaks.len()` is the number of
/// bits set in `size`, and the peaks' right-to-left fold is the RFC 6962 root of the whole list.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct Peaks {
    peaks: Vec<Hash>,
    size: u64,
}

impl Peaks {
    /// The peaks of a tree of `size` leaves, refused where their number is not the number of bits set in `size`.
    pub fn from_parts(peaks: Vec<Hash>, size: u64) -> Option<Self> {
        (size <= MAX_LEAVES && peaks.len() == size.count_ones() as usize).then_some(Self { peaks, size })
    }

    /// The peaks of `leaves`, in order.
    pub fn of(leaves: &[Hash]) -> Self {
        let mut peaks = Self::default();
        for leaf in leaves {
            peaks.push(*leaf);
        }
        peaks
    }

    pub fn peaks(&self) -> &[Hash] { &self.peaks }

    pub fn size(&self) -> u64 { self.size }

    /// Appends one leaf: it merges with every peak whose subtree is as large as what it has merged so far, which is one
    /// merge for each trailing bit set in the old size.
    #[allow(clippy::expect_used, reason = "`from_parts` and this method keep one peak for each bit set in the size. A root without one of them would commit to other leaves.")]
    pub fn push(&mut self, leaf: Hash) {
        let mut carry = leaf;
        for _ in 0..self.size.trailing_ones() {
            let left = self.peaks.pop().expect("a set bit of the size has its peak");
            carry = node_hash(&left, &carry);
        }
        self.peaks.push(carry);
        self.size += 1;
    }

    /// The RFC 6962 root of the list, with its size.
    pub fn tree_root(&self) -> TreeRoot {
        let root = self.peaks.iter().rev().copied().reduce(|right, left| node_hash(&left, &right)).unwrap_or_else(empty_root);
        TreeRoot { root, size: self.size }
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
        let end = first.checked_add(n)?;
        if n == 0 || end > size {
            return None;
        }
        let mut proof = Self { first, left: Vec::new(), right: Vec::new() };
        collect(leaves, 0, first, end, &mut proof);
        Some(proof)
    }

    /// Whether `run`, the hashes of consecutive leaves from [`Self::first`], lies in the tree `tree`: the recomputed root
    /// is `tree.root`, and every hash of the proof is used.
    pub fn verifies(&self, run: &[Hash], tree: &TreeRoot) -> bool {
        let n = run.len() as u64;
        let Some(end) = self.first.checked_add(n) else { return false };
        if n == 0 || end > tree.size || tree.size > MAX_LEAVES {
            return false;
        }
        let mut left = self.left.iter();
        let mut right = self.right.iter();
        let computed = rebuild(0, tree.size, self.first, end, run, &mut left, &mut right);
        computed == Some(tree.root) && left.next().is_none() && right.next().is_none()
    }

    /// The index just past the run of `n` leaves this proof opens.
    pub fn end(&self, n: usize) -> Option<u64> { self.first.checked_add(n as u64) }
}

/// Adds the hashes that a proof of `[first, end)` takes from the subtree of `leaves`, whose first leaf has index `lo`.
fn collect(leaves: &[Hash], lo: u64, first: u64, end: u64, proof: &mut RangeProof) {
    let hi = lo + leaves.len() as u64;
    if hi <= first {
        proof.left.push(root(leaves));
        return;
    }
    if lo >= end {
        proof.right.push(root(leaves));
        return;
    }
    if hi - lo == 1 {
        return;
    }
    let at = split(hi - lo);
    let (left, right) = leaves.split_at(at as usize);
    collect(left, lo, first, end, proof);
    collect(right, lo + at, first, end, proof);
}

fn rebuild<'a>(
    lo: u64, hi: u64, first: u64, end: u64, run: &[Hash],
    left: &mut impl Iterator<Item = &'a Hash>, right: &mut impl Iterator<Item = &'a Hash>,
) -> Option<Hash> {
    if hi <= first {
        return left.next().copied();
    }
    if lo >= end {
        return right.next().copied();
    }
    if hi - lo == 1 {
        return run.get(usize::try_from(lo - first).ok()?).copied();
    }
    let mid = lo + split(hi - lo);
    let l = rebuild(lo, mid, first, end, run, left, right)?;
    let r = rebuild(mid, hi, first, end, run, left, right)?;
    Some(node_hash(&l, &r))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn leaves(n: u64) -> Vec<Hash> {
        (0..n).map(|i| leaf_hash(b"test", &i.to_be_bytes())).collect()
    }

    #[test]
    fn incremental_tree_matches_the_original_roots_and_proofs() {
        let mut all = leaves(37);
        let mut tree = MerkleTree::default();
        for (index, leaf) in all.iter().enumerate() {
            tree.edit(index as u64, *leaf);
            assert_eq!(tree.tree_root(), TreeRoot::of(&all[..=index]));
        }
        let copy = tree.clone();
        all[23] = leaf_hash(b"test", b"replaced");
        tree.edit(23, all[23]);
        assert_eq!(tree, MerkleTree::of(&all));
        assert_ne!(copy.tree_root(), tree.tree_root());
        assert_eq!(tree.prove(18, 9), RangeProof::prove(&all, 18, 9));
        assert!(tree.prove(37, 1).is_none());
    }

    #[test]
    fn the_peaks_of_every_prefix_fold_to_the_root_of_that_prefix() {
        let all = leaves(37);
        let mut peaks = Peaks::default();
        assert_eq!(peaks.tree_root(), TreeRoot::empty());
        for n in 1..=all.len() {
            peaks.push(all[n - 1]);
            assert_eq!(peaks.tree_root(), TreeRoot::of(&all[..n]), "{n}");
            assert_eq!(peaks.peaks().len(), (n as u64).count_ones() as usize);
            assert_eq!(Peaks::from_parts(peaks.peaks().to_vec(), peaks.size()), Some(peaks.clone()));
        }
        assert_eq!(Peaks::from_parts(vec![[0; 32]], 3), None, "3 leaves have two peaks");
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
        let mut cursor = bytes.as_slice();
        assert_eq!(TreeRoot::take(&mut cursor), Some(tree));
        assert!(cursor.is_empty());
        let mut forged = Vec::new();
        TreeRoot { root: [1; 32], size: 0 }.encode_into(&mut forged);
        assert_eq!(TreeRoot::take(&mut forged.as_slice()), None);
    }
}
