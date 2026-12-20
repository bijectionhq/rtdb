use crate::production::{CutSelection, on_history, select_cut};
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

}
