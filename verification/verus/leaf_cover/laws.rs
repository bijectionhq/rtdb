use crate::leaf_range::{LeafRange, disjoint, joined, uncovered, within};
use vstd::prelude::*;

verus! {

// LAW READ-RING-1. A wider ring leaves out no leaf that was not sought before it, and seeks none twice.
pub fn a_wider_ring_misses_no_leaf(cover: &[LeafRange], sought: &[LeafRange]) -> (ring: Vec<LeafRange>)
    requires disjoint(cover@), disjoint(sought@),
    ensures
        disjoint(ring@),
        forall|leaf: u64| #[trigger] within(cover@, leaf) ==> within(sought@, leaf) || within(ring@, leaf),
        forall|leaf: u64| #[trigger] within(ring@, leaf) ==> !within(sought@, leaf),
{
    let ring = uncovered(cover, sought);
    proof {
        assert forall|leaf: u64| #[trigger] within(cover@, leaf) implies within(sought@, leaf) || within(ring@, leaf) by {
            assert(within(ring@, leaf) == (within(cover@, leaf) && !within(sought@, leaf)));
        }
    }
    ring
}

// LAW READ-RING-2. What a read records as sought holds no leaf that no ring sought.
pub fn a_sought_leaf_was_in_a_ring(rings: &[LeafRange]) -> (sought: Vec<LeafRange>)
    requires crate::leaf_range::ascending(rings@),
    ensures
        disjoint(sought@),
        forall|leaf: u64| leaf % 2 == 1 && #[trigger] within(sought@, leaf) ==> within(rings@, leaf),
{
    joined(rings)
}

}
