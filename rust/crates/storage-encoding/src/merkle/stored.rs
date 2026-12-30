//! The stored root of a tree, and what the leaves and the commitment of an audited file hash.

#![allow(unexpected_cfgs)]

use rtdb_value::codec::CanonicalCodec;

/// A tree's root with the number of leaves under it: what a fold commits to for every tree.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, CanonicalCodec, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct TreeRoot {
    pub root: [u8; 32],
    pub size: u64,
}

/// What stands before the canonical bytes of a row in its leaf.
#[derive(CanonicalCodec)]
pub struct RowLeaf {
    pub salt: [u8; 32],
    pub row: u32,
}

/// The leaf of one page in the tree of its directory.
#[derive(CanonicalCodec)]
pub struct PageLeaf {
    pub page: u32,
    pub digest: [u8; 32],
    pub salt: [u8; 32],
    pub rows: TreeRoot,
}

/// The commitment to the tree of a directory.
#[derive(CanonicalCodec)]
pub struct DirectoryCommitment {
    pub salt: [u8; 32],
    pub pages: TreeRoot,
}
