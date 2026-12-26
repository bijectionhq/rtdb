//! What the lanes of a gate leave each other. Each law runs the shipped functions, one after the other.

use vstd::prelude::*;

use crate::lanes::{LaneConcurrencyLimits, Lanes, TrafficLane, parsed, spells};

verus! {

proof fn distinct_widths_identify_the_matching_lane(
    raw: Seq<u8>, interactive: Seq<u8>, bulk: Seq<u8>, background: Seq<u8>,
)
    requires interactive.len() == 11, bulk.len() == 4, background.len() == 10,
    ensures
        (parsed(raw, interactive, bulk, background) == Some(TrafficLane::Interactive)) == spells(raw, interactive),
        (parsed(raw, interactive, bulk, background) == Some(TrafficLane::Bulk)) == spells(raw, bulk),
        (parsed(raw, interactive, bulk, background) == Some(TrafficLane::Background)) == spells(raw, background),
        raw.len() != 11 && raw.len() != 4 && raw.len() != 10 ==> parsed(raw, interactive, bulk, background) is None,
{
}

/// Every snapshot from a sound gate has a representable total equal to the places in use.
pub(crate) fn a_snapshot_counts_every_place(lanes: &Lanes) -> (out: usize)
    requires lanes.sound(),
    ensures out == lanes.uses_all(),
{
    lanes.used().active_total()
}

// LAW TRAFFIC-LANES-1. Bulk and background work never keep interactive work from its reserve.
pub(crate) fn the_reserve_is_for_interactive_work(lanes: &mut Lanes) -> (out: bool)
    requires
        old(lanes).sound(),
        old(lanes).uses(TrafficLane::Interactive) < old(lanes).bounds().reserve(),
    ensures out,
{
    proof { lanes.reserve_and_rest(); }
    lanes.take(TrafficLane::Interactive).is_ok()
}

// LAW TRAFFIC-LANES-2. A place that is taken and given back leaves every lane with what it had.
pub(crate) fn a_place_comes_back(lanes: &mut Lanes, lane: TrafficLane)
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

// LAW TRAFFIC-LANES-3. In a gate of three places or more that keeps one, the first bulk or background call gets a place, however
// many interactive calls hold one.
pub(crate) fn the_kept_place_is_for_the_others(total: usize, lanes: &mut Lanes, beside: TrafficLane) -> (out: bool)
    requires
        total >= 3,
        old(lanes).sound(),
        call_ensures(LaneConcurrencyLimits::from_total_keeping_one, (total,), old(lanes).bounds()),
        !(beside is Interactive),
        old(lanes).uses_beside() == 0,
    ensures out,
{
    proof {
        lanes.reserve_and_rest();
        assert(lanes.bounds().most(beside) > 0);
        assert(lanes.uses(TrafficLane::Interactive) <= lanes.bounds().most(TrafficLane::Interactive));
        assert(0 <= lanes.uses(TrafficLane::Bulk) && 0 <= lanes.uses(TrafficLane::Background));
    }
    lanes.take(beside).is_ok()
}

}
