use crate::production::{Preparation, activates, serves, takes_over};
use vstd::prelude::*;

verus! {

/// LAW: no preparation activates an index that some run lacks, or for which no owner answered.
pub fn an_uncovered_index_stays_inactive(preparation: Preparation, held: u64, missing: u64, owners: u32)
    requires missing > 0 || owners == 0,
{
    let out = activates(preparation, held, missing, owners);
    assert(!out);
}

/// LAW: a declaration without a stage activates only an index of a table that holds no section, so it owes no backfill.
pub fn a_populated_index_needs_a_stage(held: u64, missing: u64, owners: u32)
    requires held > 0,
{
    let typed = activates(Preparation::TypedEvolutionWithoutStage, held, missing, owners);
    let sql = activates(Preparation::SqlDeclarationWithoutStage, held, missing, owners);
    assert(!typed && !sql);
}

/// LAW: a router serves at no cut below its activation, and at each cut from there on.
pub fn a_router_serves_from_its_activation_on(at: u64, cut: u64, later: u64)
    requires cut <= later,
{
    let here = serves(Some(at), cut);
    let there = serves(Some(at), later);
    if here { assert(at <= cut); assert(there); }
    if cut < at { assert(!here); }
}

/// LAW: of two routers of one place, the order in which they are offered decides only where both have one activation.
pub fn the_newer_router_is_chosen_in_either_order(first: u64, second: u64, cut: u64)
    requires first < second, second <= cut,
{
    let newer = takes_over(Some(first), Some(second), cut);
    let older = takes_over(Some(second), Some(first), cut);
    assert(newer && !older);
}

/// LAW: no router that is activated above the cut hides one that serves there.
pub fn a_later_router_hides_none(held: u64, later: u64, cut: u64)
    requires held <= cut, cut < later,
{
    let out = takes_over(Some(held), Some(later), cut);
    assert(!out);
}

}
