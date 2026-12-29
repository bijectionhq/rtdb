//! A physical rewrite keeps a revision only for the same block with the same retractions.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn revision_agrees<F: FnOnce() -> bool>(same_block: bool, masks: F, reuse: bool) -> bool {
    if same_block { call_ensures(masks, (), reuse) } else { !reuse }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires same_block ==> call_requires(masks, ()),
    ensures revision_agrees(same_block, masks, out),
))]
pub(super) fn reusable<F: FnOnce() -> bool>(same_block: bool, masks: F) -> bool {
    same_block && masks()
}

/// Only the persisted sizes and slot images participate in extent equality.
/// The writer's projection provenance is absent from a cold image.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires left == right ==> call_requires(slots, ()),
    ensures if left == right { call_ensures(slots, (), out) } else { !out },
))]
pub(super) fn same_extent<F: FnOnce() -> bool>(left: (u64, u64, usize), right: (u64, u64, usize), slots: F) -> bool {
    left.0 == right.0 && left.1 == right.1 && left.2 == right.2 && slots()
}

/// The same bytes can mean raw values at one cut and references at another.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> previous == Some((true, through)),
))]
pub(super) fn same_projection(previous: Option<(bool, u64)>, through: u64) -> bool {
    match previous {
        Some((same_block, cut)) => same_block && cut == through,
        None => false,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::{same_extent, same_projection};

    #[test]
    fn projection_reuse_requires_both_the_block_and_the_value_cut() {
        assert!(!same_projection(None, 0));
        assert!(!same_projection(Some((false, 5)), 5));
        assert!(!same_projection(Some((true, 4)), 5));
        assert!(same_projection(Some((true, 5)), 5));
    }

    #[test]
    fn unequal_sizes_skip_slot_comparison() {
        let sizes = (12, 8, 24);
        assert!(!same_extent(sizes, (12, 8, 25), || unreachable!()));
        assert!(!same_extent(sizes, sizes, || false));
        assert!(same_extent(sizes, sizes, || true));
    }
}
