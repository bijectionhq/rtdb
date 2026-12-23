use crate::production::{Preparation, activates, missed_erase, outlives_rows, serves, takes_model, takes_over, trains_again};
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

/// LAW: an erase takes each model that a closed unit trained, and each model of the place at which a row was taken whole.
pub fn an_erase_takes_the_model_of_its_sample(unit: bool, row: bool, generation: bool, place: bool)
    requires unit || (row && place),
{
    let out = takes_model(unit, row, generation, place);
    assert(out);
}

/// LAW: a row whose place under an earlier definition is not known takes the models of that definition.
pub fn an_earlier_generation_is_taken_whole(unit: bool, place: bool) {
    let out = takes_model(unit, true, false, place);
    assert(out);
}

/// LAW: an erase that reached no row of the table and no unit of the model leaves it.
pub fn an_erase_elsewhere_takes_no_model(generation: bool, place: bool) {
    let out = takes_model(false, false, generation, place);
    assert(!out);
}

/// LAW: every model from before this database knew of an erase elsewhere missed it, and none from after it did.
pub fn a_model_missed_the_erases_known_after_it(staged: u64, learned: u64) {
    let out = missed_erase(staged, Some(learned));
    if staged < learned { assert(out); } else { assert(!out); }
}

/// LAW: once the floor has reached the removal of a row, a model that was staged before the removal is taken.
pub fn no_model_outlives_a_removed_row(staged: u64, removed: u64, floor: u64)
    requires staged < removed, removed <= floor,
{
    let out = outlives_rows(staged, floor, true);
    assert(out);
}

/// LAW: within the pause nothing is trained again, and once it is over it stays over.
pub fn a_place_waits_once(now: i64, later: i64, taken: i64, pause: u32)
    requires 0 <= taken, now <= later,
{
    let here = trains_again(now, Some(taken), pause);
    let there = trains_again(later, Some(taken), pause);
    if now < taken + pause { assert(!here); }
    if here { assert(there); }
}

}
