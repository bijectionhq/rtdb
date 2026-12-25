//! Laws of the walk of a region, over the functions that take it.

use crate::leaf_walk::{Leaf, LeafHead, LeafPlace, LeafWalk, behind_page, leaf, leaf_at, leaf_before, leaves_chain, leaves_have_an_order, take_entry};
use vstd::{prelude::*, relations::{sorted_by, total_ordering}, seq_lib::lemma_sorted_unique};

verus! {

pub(crate) open spec fn may_go_first() -> spec_fn(Leaf, Leaf) -> bool { |a: Leaf, b: Leaf| !leaf_before(b, a) }

/// LEAF-WALK-1: no entry comes behind one that stands later.
fn an_entry_comes_no_earlier_than_the_last<E>(
    walk: &mut LeafWalk<E>, after_one: Option<LeafHead<E>>, after_other: Option<LeafHead<E>>,
)
    requires old(walk).sound(),
{
    if let Some(one) = take_entry(walk, after_one) {
        if let Some(other) = take_entry(walk, after_other) {
            assert(!leaf_before(leaf(other.order), leaf(one.order)));
        }
    }
}

/// LEAF-WALK-3: where a page ends at an entry, no entry that comes later would have joined it.
fn what_follows_a_full_page_is_behind_it(last: Option<LeafPlace<'_>>, one: LeafPlace<'_>, other: LeafPlace<'_>)
    requires !leaf_before(leaf_at(other), leaf_at(one)),
{
    if behind_page(last, one) {
        let later = behind_page(last, other);
        proof {
            let end = leaf_at(last->Some_0);
            leaves_have_an_order(end, leaf_at(one));
            leaves_have_an_order(end, leaf_at(other));
            if !leaf_before(end, leaf_at(other)) {
                // The other stands no later than the end, and the one no later than the other.
                leaves_chain(leaf_at(one), leaf_at(other), end);
            }
            assert(later);
        }
    }
}

/// LEAF-WALK-2: two walks that met the same leaves met them in one order, whichever runs held them. So the replay of a page
/// asks for each entry in the turn in which the read did.
pub(crate) proof fn two_walks_over_the_same_leaves_agree(read: Seq<Leaf>, replay: Seq<Leaf>)
    requires
        sorted_by(read, may_go_first()),
        sorted_by(replay, may_go_first()),
        read.to_multiset() == replay.to_multiset(),
    ensures read == replay,
{
    let order = may_go_first();
    assert forall|a: Leaf| #[trigger] order(a, a) by { leaves_have_an_order(a, a); }
    assert forall|a: Leaf, b: Leaf| #[trigger] order(a, b) && #[trigger] order(b, a) implies a == b by { leaves_have_an_order(a, b); }
    assert forall|a: Leaf, b: Leaf| #[trigger] order(a, b) || #[trigger] order(b, a) by { leaves_have_an_order(a, b); }
    assert forall|a: Leaf, b: Leaf, c: Leaf| #[trigger] order(a, b) && #[trigger] order(b, c) implies order(a, c) by {
        leaves_chain(a, b, c);
    }
    assert(total_ordering(order));
    lemma_sorted_unique(read, replay, order);
}

}
