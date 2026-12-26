// What a first expiry says of the expiries that the selected places store.

use crate::proved::{after_examining, next_instant, settled, told, Place, Proved, Told};
use vstd::prelude::*;

verus! {

/// A stale index hit cannot shorten a subsequent seek.
fn next_place_bound(
    first: Option<i64>, upper: Option<i64>, expires: Option<i64>, valid: bool, nominated: bool,
) -> (bound: Option<i64>)
    ensures
        (!valid || !nominated || expires is None) ==>
            bound == crate::first_expiry_step::search_end_spec(first, upper),
        (valid && nominated && expires is Some) ==> bound == crate::first_expiry_step::earliest_of(first, expires),
        first matches Some(at) ==> (bound matches Some(stop) && stop <= at),
{
    let hit = crate::first_expiry_step::confirmed(expires, valid, nominated);
    let next = crate::first_expiry_step::sooner(first, hit);
    crate::first_expiry_step::search_end(next, upper)
}

/// The ordered seek and the requested interval include exactly the same instants.
pub proof fn seek_covers_interval(after: i64, through: i64, lower: i64, upper: Option<i64>, instant: i64)
    requires next_instant(after, Some(lower)), next_instant(through, upper),
    ensures (after < instant <= through) <==>
        (lower <= instant && (upper matches Some(end) ==> instant < end)),
{
}

/// Splitting the work between two pages cannot create another entry of budget.
pub proof fn consecutive_windows(before: usize, one: usize, between: usize, two: usize, left: usize)
    requires after_examining(before, one, between), after_examining(between, two, left),
    ensures
        one + two >= before ==> left == 0,
        one + two < before ==> left + one + two == before,
{
}

/// `proved` holds of the expiries `stored` in the asked interval by the places searched so far.
pub open spec fn holds(proved: Proved, stored: Set<i64>) -> bool {
    &&& proved.first matches Some(first) ==> stored.contains(first)
    &&& forall|at: i64| #[trigger] stored.contains(at) ==> {
        ||| proved.first matches Some(first) && first <= at
        ||| proved.open matches Some(open) && open <= at
    }
}

/// What the search of one place says of the expiries `stored` that it holds in the interval. The search ended at the first
/// expiry already found, where there was one.
pub open spec fn searched(place: Place, until: Option<i64>, stored: Set<i64>) -> bool {
    match place {
        Place::First(first) => stored.contains(first) && forall|at: i64| #[trigger] stored.contains(at) ==> first <= at,
        Place::Nothing => forall|at: i64| #[trigger] stored.contains(at) ==> (until matches Some(until) && until <= at),
        Place::Open(from) => forall|at: i64| #[trigger] stored.contains(at) ==> from <= at,
    }
}

pub proof fn no_place_proves_nothing()
    ensures holds(Proved { first: None, open: None }, Set::<i64>::empty()),
{
}

/// One more place keeps the proof, although it was searched only below the first expiry already found.
pub proof fn one_more_place_keeps_the_proof(proved: Proved, stored: Set<i64>, place: Place, more: Set<i64>, out: Proved)
    requires holds(proved, stored), searched(place, proved.first, more), settled(proved, place, out),
    ensures holds(out, stored.union(more)),
{
    assert forall|at: i64| #[trigger] stored.union(more).contains(at) implies {
        ||| out.first matches Some(first) && first <= at
        ||| out.open matches Some(open) && open <= at
    } by {
        assert(stored.contains(at) || more.contains(at));
    }
}

/// The answer names an instant only where a stored row expires at it and none expires earlier. It says that none expires only
/// where none does, and otherwise it names an instant that no expiry precedes.
pub proof fn the_answer_is_the_first_expiry(proved: Proved, stored: Set<i64>, out: Told)
    requires holds(proved, stored), told(proved, out),
    ensures match out {
        Told::At(first) => stored.contains(first) && forall|at: i64| #[trigger] stored.contains(at) ==> first <= at,
        Told::Absent => forall|at: i64| !#[trigger] stored.contains(at),
        Told::Unknown(from) => forall|at: i64| #[trigger] stored.contains(at) ==> from <= at,
    },
{
}

}
