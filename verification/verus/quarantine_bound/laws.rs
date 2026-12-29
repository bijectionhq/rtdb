use crate::quarantine_step::{Bound, bound, verified_bound_step};
use vstd::prelude::*;

verus! {

fn only_the_fenced_tip_is_certified(applied: u64, tip: u64) {
    if let Some(end) = verified_bound_step(applied, tip) {
        assert(end == applied && end == tip);
    }
}

fn reading_the_whole_log_certifies_its_tip(tip: u64) {
    let end = verified_bound_step(tip, tip);
    assert(end == Some(tip));
}

/// The order of another incident takes no log from its writer and reads none.
fn another_incident_touches_no_log(named: bool, marked: bool, parked: bool, open: bool) -> (out: Bound)
    requires !named || !marked,
    ensures out is Refused,
{
    bound(named, marked, parked, open)
}

/// A log that a writer may still append to is taken from it first, and is read once it is parked.
fn a_log_is_read_only_after_it_was_taken(open: bool) {
    let first = bound(true, true, false, true);
    assert(first is Take);
    let next = bound(true, true, true, open);
    assert(next is Read);
}

}
