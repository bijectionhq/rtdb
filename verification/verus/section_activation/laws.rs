use crate::activation_step::{outlives_rows, serves, takes_model, takes_over, trains_again};
use crate::lifecycle::SectionCoverage;
use vstd::prelude::*;

verus! {

/// No number of held sections can compensate for an absent owner answer or a missing run.
pub fn coverage_ignores_held_sections(held: u64, missing: u64, owners: u32) -> (out: bool)
    ensures out == (owners > 0 && missing == 0),
{
    let counts = SectionCoverage { held, missing, owners };
    counts.complete()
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

/// LAW: once either floor has reached the removal of a row, a model that was staged before the removal is taken.
pub fn no_model_outlives_a_removed_row(staged: u64, removed: u64, raised: u64, reached: u64)
    requires staged < removed, removed <= raised || removed <= reached,
{
    let out = outlives_rows(staged, raised, reached, true);
    assert(out);
}

/// LAW: within the pause nothing is trained again, and once it is over it stays over.
pub fn a_place_waits_once(now: i64, later: i64, taken: i64, pause: u32)
    requires 0 <= taken, now <= later,
{
    let here = trains_again(now, Some(taken), pause);
    let there = trains_again(later, Some(taken), pause);
    proof { if now < taken + pause { assert(!here); } }
    if here { assert(there); }
}

}
