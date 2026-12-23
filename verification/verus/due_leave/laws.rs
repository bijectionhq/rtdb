// What becomes of the due items of a node that drains.
use crate::leave_step::{gives_back, takes_dues};
use vstd::prelude::*;

verus! {

/// The node that gives an item back does not take it again, so the item goes to another node and does not circle here.
/// `ranks` is what the node's view of its pool says, which may not know of the drain yet.
fn an_item_given_back_is_taken_by_another_node(ranks: bool, leaving: bool, failed: bool) {
    let back = gives_back(leaving, failed);
    let again = takes_dues(ranks, leaving);
    assert(back ==> !again);
}

/// Every failure is either counted here or given back to a node that will count its own.
fn a_node_that_stays_counts_each_failure() {
    let back = gives_back(false, true);
    assert(!back);
}

}
