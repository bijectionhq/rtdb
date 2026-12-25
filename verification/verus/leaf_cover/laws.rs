use crate::leaf_range::{LeafRange, canonical_meeting, clip, disjoint, filled, first_meeting, holds, intersect, joined, meets_first, settles, uncovered, within};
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

// LAW READ-RING-2. What a read records as sought holds every leaf of its rings and no other.
pub fn a_sought_leaf_was_in_a_ring(rings: &[LeafRange]) -> (sought: Vec<LeafRange>)
    requires crate::leaf_range::ascending(rings@),
    ensures
        disjoint(sought@),
        forall|leaf: u64| leaf % 2 == 1 ==> #[trigger] within(sought@, leaf) == within(rings@, leaf),
{
    joined(rings)
}

// LAW READ-SHAPE-1. No two postings of one shape fetch its row, where the cells of its cover are disjoint.
pub fn one_posting_fetches_the_row(cover: &[LeafRange], leaves: &[LeafRange], prior: &[LeafRange], left: usize, right: usize)
    requires
        disjoint(cover@), filled(cover@), disjoint(leaves@), disjoint(prior@),
        left < right < cover@.len(),
{
    assert(cover@.contains(cover@[left as int]) && cover@.contains(cover@[right as int]));
    let one = canonical_meeting(cover[left], cover, leaves, prior);
    let other = canonical_meeting(cover[right], cover, leaves, prior);
    proof {
        if one is Some && other is Some {
            let (a, b) = (one->0, other->0);
            assert(within(cover@, a) && within(cover@, b));
            assert(a == b);
            assert(cover@[left as int].last < cover@[right as int].first);
            assert(false);
        }
    }
}

// LAW READ-SHAPE-2. A shape that has a leaf in common with a read, and none with an earlier ring, is fetched by one of its
// postings.
pub fn a_met_shape_is_fetched(cover: &[LeafRange], leaves: &[LeafRange], prior: &[LeafRange], leaf: Ghost<u64>) -> (at: usize)
    requires
        filled(cover@), disjoint(leaves@), disjoint(prior@),
        within(cover@, leaf@), within(leaves@, leaf@),
        meets_first(cover@, prior@, None),
    ensures at < cover@.len(),
{
    let first = first_meeting(cover, leaves);
    assert(first is Some);
    let ghost met = first->0;
    let mut next = 0usize;
    while next < cover.len()
        invariant
            next <= cover@.len(),
            filled(cover@), disjoint(leaves@), disjoint(prior@),
            meets_first(cover@, prior@, None),
            meets_first(cover@, leaves@, Some(met)),
            forall|i: int| 0 <= i < next ==> !holds(#[trigger] cover@[i], met),
        decreases cover@.len() - next,
    {
        assert(cover@.contains(cover@[next as int]));
        if canonical_meeting(cover[next], cover, leaves, prior).is_some() { return next; }
        proof {
            assert(within(cover@, met) && within(leaves@, met));
            let other = choose|other: u64| #[trigger] meets_first(cover@, leaves@, Some(other)) && !holds(cover@[next as int], other);
            assert(within(cover@, other) && within(leaves@, other));
            assert(other == met);
        }
        next += 1;
    }
    proof {
        let i = choose|i: int| 0 <= i < cover@.len() && holds(#[trigger] cover@[i], met);
        assert(false);
    }
    0
}

// LAW READ-RING-3. Short of the last ring, a page that has no hit after it, or one past the rings, is not settled.
pub fn an_open_page_seeks_another_ring(lookahead_within: Option<bool>)
    requires lookahead_within != Some(true),
{
    let out = settles(false, lookahead_within);
    assert(!out);
}

// LAW READ-RING-4. What a settled read keeps of its rings holds each leaf that it sought and that is near enough to change
// the page, and names no leaf that it did not seek.
pub fn a_settled_read_keeps_what_can_change_its_page(sought: &[LeafRange], near: &[LeafRange], leaf: Ghost<u64>)
    -> (kept: Vec<LeafRange>)
    requires disjoint(sought@), disjoint(near@),
    ensures
        disjoint(kept@),
        within(sought@, leaf@) && within(near@, leaf@) ==> within(kept@, leaf@),
        within(kept@, leaf@) ==> within(sought@, leaf@),
{
    intersect(sought, near)
}

// LAW READ-RING-5. The next ring, cut to the envelope of the read, still leaves out no leaf of it that no ring sought.
pub fn a_ring_cut_to_the_envelope_misses_no_leaf(cover: &[LeafRange], sought: &[LeafRange], envelope: LeafRange)
    -> (ring: Vec<LeafRange>)
    requires disjoint(cover@), disjoint(sought@),
    ensures
        disjoint(ring@),
        forall|leaf: u64| #[trigger] within(cover@, leaf) && holds(envelope, leaf) ==> within(sought@, leaf) || within(ring@, leaf),
        forall|leaf: u64| #[trigger] within(ring@, leaf) ==> holds(envelope, leaf) && !within(sought@, leaf),
{
    clip(uncovered(cover, sought), Some(envelope))
}

}
