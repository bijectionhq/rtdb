use crate::publish_step::{attaches_tail, can_close_below, covers_cut, erase_since_plan};
use vstd::prelude::*;

verus! {

pub fn a_tail_cannot_skip_unflushed_rows(flushed: u64, lower: u64, upper: u64, at: u64)
    requires flushed < lower,
{
    let accepted = attaches_tail(flushed, lower, upper, at);
    assert(!accepted);
}

pub fn a_recorded_rewrite_can_cover_only_earlier_erases(base: u64, erase: u64, at: u64, covered: u64)
    requires base < erase < at, covered < erase,
{
    let stale = erase_since_plan(base, erase, at, Some(covered));
    assert(stale);
}

pub fn a_floor_needs_a_full_flushed_prefix(bound: u64, floor: u64, flushed: u64)
    requires flushed < bound,
{
    let accepted = can_close_below(bound, floor, flushed);
    assert(!accepted);
}

pub fn the_removal_cut_does_not_retain_the_input(open: u64, removed: u64) {
    let reachable = covers_cut(open, Some(removed), removed);
    assert(!reachable);
}

}
