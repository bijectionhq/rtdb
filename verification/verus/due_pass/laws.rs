// What the walk over the segments relies on when a listing fails.
use crate::pass_step::{Listed, Place, place_after};
use vstd::prelude::*;

verus! {

/// A place that never answers again does not hold the walk: after two failures it begins at the start, and reaches all again.
fn a_place_that_expired_holds_the_walk_for_two_turns() {
    let once = place_after(Place::After, Listed::Failed);
    assert(once == Some(Place::Retry));
    let twice = place_after(Place::Retry, Listed::Failed);
    assert(twice == Some(Place::Start));
}

/// A page that is not the last one never ends the walk.
fn a_page_with_a_next_one_goes_on(place: Place) {
    let next = place_after(place, Listed::More);
    assert(next == Some(Place::After));
}

/// One failure loses no place.
fn one_failure_does_not_begin_again(place: Place)
    requires place is After,
{
    let next = place_after(place, Listed::Failed);
    assert(next != Some(Place::Start));
}

}
