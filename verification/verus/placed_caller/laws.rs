// Which orders of a data node Control never admits, and which pools they never use.
use crate::placed_step::{goes_on, may_bear, placed_step, Actor, PlacedStep, Room, Shown};
use vstd::prelude::*;

verus! {

/// A chain admits no order whose actor names another key than its own, whatever else fits.
pub fn a_node_never_orders_under_another_key(shown: Shown)
    requires shown.actor == (Actor::Key { same: false }),
{
    let out = placed_step(shown);
    assert(out is AnotherCaller);
}

/// The receipt of somebody else is never taken or read under this chain.
pub fn a_node_never_takes_the_receipt_of_another(shown: Shown)
    requires !shown.receipt,
{
    let out = placed_step(shown);
    assert(out is AnotherCaller);
}

/// A chain that does not cover the database, or does not order the verb, admits nothing.
pub fn a_chain_admits_only_what_it_grants(shown: Shown)
    requires !shown.ordered || !shown.database || !shown.name,
{
    let out = placed_step(shown);
    assert(!(out is Admitted));
}

/// No database is put into a pool that the chain does not cover, whatever room the pool has and whatever it holds.
pub fn no_database_leaves_the_cover(room: Room, holds_range: bool) {
    let out = may_bear(false, room, holds_range);
    assert(!out);
}

/// Only a range that was forked in the pool itself is taken without headroom, and nothing is taken without a live node.
pub fn only_a_prepared_range_waives_headroom(covered: bool, holds_range: bool) {
    let full = may_bear(covered, Room::Full, false);
    assert(!full);
    let empty = may_bear(covered, Room::NoNode, holds_range);
    assert(!empty);
}

/// A repeat acts in an uncovered pool only to answer what took effect there.
pub fn a_repeat_acts_in_no_uncovered_pool() {
    let open = goes_on(false, false);
    assert(!open);
    let answered = goes_on(true, false);
    assert(answered);
}

}
