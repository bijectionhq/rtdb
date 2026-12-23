// What the intake of a burst and the budget of a group promise.
use crate::group_budget::{GroupBudget, Intake, estimate_bytes};
use vstd::prelude::*;

verus! {

/// A burst that takes in at most what it is told holds no more writes than it has places.
fn the_places_of_a_burst_are_never_overfilled(intake: &Intake, admitted: usize, taken: usize)
    requires
        intake.published <= admitted,
        admitted - intake.published <= intake.places(),
        admitted <= intake.most(),
{
    let limit = intake.limit(admitted);
    if taken <= limit {
        assert(admitted + taken - intake.published <= intake.places());
        assert(admitted + taken <= intake.most());
    }
}

/// A burst with a place takes in its first write, so an ordered write is never left out.
fn a_burst_starts(capacity: usize, rounds: usize)
    requires capacity > 0,
{
    let limit = Intake::over(capacity, rounds).limit(0);
    assert(limit == capacity);
}

/// Every write brings a group closer to its end, whatever it is estimated at.
fn a_group_ends(budget: &mut GroupBudget, mutations: u64, canonical: Option<u64>)
    requires old(budget).bytes > 0,
    ensures final(budget).bytes < old(budget).bytes,
{
    budget.charge(estimate_bytes(mutations, canonical), mutations);
}

}
