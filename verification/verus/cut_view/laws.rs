use crate::production::{CutSelection, FloorHeld, floor_held, on_history, select_cut, select_epoch};
use vstd::prelude::*;

verus! {

// The replacement head can grow arbitrarily far beyond the inherited prefix.
pub fn regrowth_cannot_restore_an_origin(cap: u64, position: u64, head: u64)
    requires cap < position, position <= head,
{
    let numeric = select_cut(0, head, position);
    assert(numeric is Admitted);
    let inherited = on_history(false, Some(cap), position);
    let foreign = on_history(false, None, position);
    let own = on_history(true, None, position);
    assert(!inherited && !foreign && own);
}

pub fn the_inherited_boundary_is_inclusive(cap: u64) {
    let kept = on_history(false, Some(cap), cap);
    assert(kept);
}

// LAW CV1: a cut below the floor in force is retired, whatever the head.
pub fn below_the_floor_is_retired(floor: u64, head: u64, position: u64)
    requires position < floor,
{
    let out = select_cut(floor, head, position);
    assert(out is Retired);
}

// LAW CV3: a cut past the head the view replayed is ahead once it is at or above the floor.
pub fn past_the_head_is_ahead(floor: u64, head: u64, position: u64)
    requires floor <= position, head < position,
{
    let out = select_cut(floor, head, position);
    assert(out is Ahead);
}

// Completeness: every cut of the retained interval is admitted.
pub fn inside_the_interval_is_admitted(floor: u64, head: u64, position: u64)
    requires floor <= position, position <= head,
{
    let out = select_cut(floor, head, position);
    assert(out is Admitted);
}

// Freshness: an epoch expectation is a cut view whose coordinate is the epoch. It admits exactly the expected epoch,
// retires an older one and refuses as ahead one a change advanced since.
pub fn an_epoch_is_admitted_exactly_at_the_expected_epoch(expected: u64, observed: u64) {
    let out = select_epoch(expected, observed);
    assert((out is Admitted) == (observed == expected));
    assert((out is Retired) == (observed < expected));
    assert((out is Ahead) == (expected < observed));
}

// A floor that the head covers is never refused as ahead: only a later head could cure that, and none does.
pub fn a_covered_floor_is_no_reason_to_wait(head: u64, later: u64, resolved: u64, floor: u64)
    requires floor <= head, head <= later,
{
    let now = floor_held(None::<u64>, head, resolved, floor);
    let then = floor_held(None::<u64>, later, resolved, floor);
    assert(!(now is HeadBehind) && then == now);
}

// A floor that a restore undid is never held and never waited for, however far the head and the cut have moved past it.
pub fn an_undone_floor_is_never_held(marker: u64, head: u64, resolved: u64, floor: u64)
    requires floor < marker, marker <= resolved, resolved <= head,
{
    let out = floor_held(Some(marker), head, resolved, floor);
    assert(out == FloorHeld::Undone(marker));
}

}
