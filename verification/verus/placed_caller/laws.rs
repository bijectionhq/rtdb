// Which orders of a data node Control never admits.
use crate::placed_step::{placed_step, Actor, PlacedStep, Shown};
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

}
