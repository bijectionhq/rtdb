//! Whether a head move closes the publications staged before it.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a head that moved from `before` to `after` closes every publication staged at or below `before`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (before < after),
))]
pub fn fences_publication(before: u64, after: u64) -> bool { before < after }

#[cfg(test)]
#[test]
fn only_a_moved_head_fences_a_publication() {
    assert!(fences_publication(4, 5));
    assert!(!fences_publication(5, 5));
}
