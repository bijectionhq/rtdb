//! Leaf-range construction for spatial cover cells.

#![allow(unexpected_cfgs)]

use rtdb_index::spatial::LeafRange;
#[cfg(all(verus_keep_ghost, feature = "verus"))]
use vstd::prelude::{verus_spec, verus_verify};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_verify)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out =>
    ensures out.first == bounds.0, out.last == bounds.1,
))]
pub(super) fn cover_leaf_range(bounds: (u64, u64)) -> LeafRange {
    LeafRange { first: bounds.0, last: bounds.1 }
}
