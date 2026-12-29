//! Composition of the decisions used by production callers.

use crate::coverage_step;
use vstd::prelude::*;

verus! {

proof fn a_drop_incident_is_specific_to_its_end(end: u64, other: u64)
    requires other != end,
    ensures
        coverage_step::recorded(end, coverage_step::drop_position(Some(coverage_step::Ending::Drop(end)))),
        !coverage_step::recorded(other, coverage_step::drop_position(Some(coverage_step::Ending::Drop(end)))),
        !coverage_step::recorded(end, coverage_step::drop_position(Some(coverage_step::Ending::Other))),
{
}

/// A present tombstone settles the lookup even when it names no drop.
/// A matching retirement cannot then supply the missing drop.
fn a_tombstone_controls_the_incident(
    stone: Option<coverage_step::Ending>, retirement: Option<coverage_step::Ending>, incident: Option<u64>,
) {
    let end = match coverage_step::after_tombstone(stone) {
        coverage_step::Lookup::Resolved(answer) => answer,
        coverage_step::Lookup::Retirement => coverage_step::drop_end(retirement),
    };
    let excused = match end {
        Some(at) => coverage_step::incident_matches(at, incident),
        None => false,
    };
    assert(excused <==> (incident is Some && incident == coverage_step::drop_position(
        match stone { Some(_) => stone, None => retirement },
    )));
}

proof fn ordered_ranges_stay_ordered_across_a_middle_range(a: (u64, u64), b: (u64, u64), c: (u64, u64))
    requires coverage_step::in_order(a, b), coverage_step::in_order(b, c),
    ensures coverage_step::in_order(a, c),
{
}

}
