//! What the lanes of a gate leave each other. Each law runs the shipped functions, one after the other.

use vstd::prelude::*;

use crate::lanes::{Lanes, TrafficLane};

verus! {

// LAW TRAFFIC-LANES-1. Bulk and background work never keep interactive work from its reserve.
pub fn the_reserve_is_for_interactive_work(lanes: &mut Lanes) -> (out: bool)
    requires
        old(lanes).sound(),
        old(lanes).uses(TrafficLane::Interactive) < old(lanes).bounds().reserve(),
    ensures out,
{
    proof { lanes.reserve_and_rest(); }
    lanes.take(TrafficLane::Interactive).is_ok()
}

// LAW TRAFFIC-LANES-2. A place that is taken and given back leaves every lane with what it had.
pub fn a_place_comes_back(lanes: &mut Lanes, lane: TrafficLane)
    requires old(lanes).sound(),
    ensures
        final(lanes).sound(),
        forall|other: TrafficLane| #[trigger] final(lanes).uses(other) == old(lanes).uses(other),
{
    if lanes.take(lane).is_ok() {
        assert(lanes.uses(lane) > 0);
        lanes.give_back(lane);
    }
}

}
