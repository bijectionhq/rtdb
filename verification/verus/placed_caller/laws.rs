// Which orders of a data node Control never admits, and which pools they never use.
use crate::placed_step::{goes_on, may_bear, placed_step, Actor, PlacedStep, Room, Shown};
use vstd::prelude::*;

verus! {

/// A chain admits no order whose actor names another key than its own, whatever else fits.
pub fn a_node_never_orders_under_another_key(shown: Shown)
    requires shown.actor == (Actor::Key { same: false }),
{
    let foreign_key = placed_step(shown);
    assert(foreign_key is AnotherCaller);
}

/// The receipt of somebody else is never taken or read under this chain.
pub fn a_node_never_takes_the_receipt_of_another(shown: Shown)
    requires !shown.receipt,
{
    let foreign_receipt = placed_step(shown);
    assert(foreign_receipt is AnotherCaller);
}

/// A chain that does not cover the database, or does not order the verb, admits nothing.
pub fn a_chain_admits_only_what_it_grants(shown: Shown)
    requires !shown.ordered || !shown.database || !shown.name,
{
    let out = placed_step(shown);
    assert(!(out is Admitted));
}

/// No database is put into a pool that the chain does not cover, whatever room the pool has.
pub fn no_database_leaves_the_cover(room: Room) {
    let out = may_bear(false, room);
    assert(!out);
}

/// Placement needs both headroom and a live node, even in a covered pool.
pub fn placement_needs_headroom_and_a_live_node(covered: bool) {
    let full = may_bear(covered, Room::Full);
    assert(!full);
    let empty = may_bear(covered, Room::NoNode);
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
