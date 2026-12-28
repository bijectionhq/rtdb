//! How the walk of a range proof takes one subtree: from the proof, or from the run.
//!
//! `verification/verus/w27_c01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a subtree that ends at `hi` lies wholly before the run that begins at `first`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> hi <= first))]
pub(super) fn is_before(hi: u64, first: u64) -> bool {
    hi <= first
}

/// Whether the subtree of the leaves `[lo, hi)` is one leaf, which has no two children.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires lo < hi,
    ensures out <==> hi == lo + 1,
))]
pub(super) fn is_leaf(lo: u64, hi: u64) -> bool {
    hi - lo == 1
}

/// The place of the next hash that the walk takes from one side of a proof, or none once each of its `held` ones is used.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> used >= held,
    out matches Some(at) ==> at == used && at < held,
))]
pub(super) fn next_unused(used: usize, held: usize) -> Option<usize> {
    if used < held { Some(used) } else { None }
}
