//! Laws of the walk of a region, over the functions that take it.

use crate::leaf_walk::{Leaf, LeafHead, LeafWalk, leaf, leaf_before, leaves_chain, leaves_have_an_order, take_entry};
use vstd::{prelude::*, relations::{sorted_by, total_ordering}, seq_lib::lemma_sorted_unique};

verus! {

pub open spec fn may_go_first() -> spec_fn(Leaf, Leaf) -> bool { |a: Leaf, b: Leaf| !leaf_before(b, a) }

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

/// LEAF-WALK-2: two walks that met the same leaves met them in one order, whichever runs held them. So the replay of a page
/// asks for each entry in the turn in which the read did.
pub proof fn two_walks_over_the_same_leaves_agree(read: Seq<Leaf>, replay: Seq<Leaf>)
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
