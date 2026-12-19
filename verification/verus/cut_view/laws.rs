use crate::production::{CutSelection, select_cut};
use vstd::prelude::*;

verus! {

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
