//! Composition of the production steps at admission, delivery and recovery boundaries.

use crate::{histories_step, ingress_step, physical_step, revocations_step, spans_step};
use crate::owner_counters_step as counters;
use vstd::prelude::*;

verus! {

/// Writer observation and feed delivery agree even when the writer disappears at epoch zero.
fn a_writer_change_invalidates_both_observation_and_wake(epoch: u64, current: Option<u64>) {
    let serving = counters::counter_writer(current, epoch);
    assert(!serving == revocations_step::changed(Some(epoch), current));
}

/// Passing the cell check never exempts a completed read from the epoch check after refresh.
fn only_the_original_writer_can_apply_an_observation<T>(same_cell: bool, original: u64, current: u64, value: T)
    -> (out: Option<T>)
    ensures out == if same_cell && original == current { Some(value) } else { None },
{
    match revocations_step::for_cell(same_cell, value) {
        Some(observed) => revocations_step::for_epoch(original, current, observed),
        None => None,
    }
}

fn a_clipped_page_and_a_failed_read_both_require_recovery(wakes: Vec<u32>, next: u32) {
    let ghost original = wakes@;
    let partial = counters::counter_projection::<u32, u8>(Ok((wakes, Some(next))));
    let failed = counters::counter_projection::<u32, u8>(Err(1));
    assert(partial.0@ == original && partial.1);
    assert(failed.0@.len() == 0 && failed.1);
    let complete = counters::counter_projection::<u32, u8>(Ok((partial.0, None)));
    assert(!complete.1 && complete.0@ == original);
}

fn a_home_wake_survives_projection(scope: u64, at: i64) {
    let fields = counters::wake_fields(scope, 0, Some(at));
    let missing = counters::wake_fields(scope, 0, None);
    assert(fields == Some((Some(scope), Some(0u32), at)) && missing is None);
}

proof fn the_first_decoded_root_establishes_a_nonempty_set(roots: Seq<u64>, root: u64)
    ensures ingress_step::can_build(roots.push(root).len() as int),
{
}

proof fn parking_invalidates_a_bound_reader(epoch: u64, configured: bool)
    ensures
        !revocations_step::enabled(configured, true),
        revocations_step::changed(Some(epoch), None),
{
}


proof fn a_covered_source_advances_one_row(first: usize, place: int, reaches: bool)
    requires spans_step::inside(reaches, Some(first)), 0 <= place,
    ensures
        spans_step::offset(Some(first), place + 1) == spans_step::offset(Some(first), place) + 1,
        !spans_step::inside(reaches, None),
{
}

fn retention_charges_only_admitted_documents(admitted: bool, put: bool, erase: bool, overhead: usize, bytes: usize)
    requires !(put && erase),
{
    let projected = histories_step::project_header(admitted, put, erase);
    let charge = histories_step::charge_document(put, erase);
    assert(projected <==> (admitted && charge is Some));
    if projected {
        let earlier = histories_step::before_erase(erase);
        assert(earlier == (charge == Some(true)));
        let total = histories_step::event_charge(overhead, if put { bytes } else { 0 });
        assert(total >= overhead);
        assert(erase ==> total == overhead);
        assert(put ==> total == histories_step::capped(overhead + bytes));
    }
}

proof fn an_admitted_erase_is_retained_without_a_document(overhead: usize)
    ensures
        histories_step::projects(true, false, true),
        histories_step::retained(false, true) == Some(false),
        histories_step::capped(overhead + 0) == overhead,
{
}

proof fn a_late_incident_requires_a_strict_lower_bound(deadline: i64, lower: i64, upper: i64)
    ensures
        physical_step::report(physical_step::judgment(deadline, Some((lower, upper))), true, false)
            == Some(true) <==> lower > deadline,
{
}

proof fn missing_and_straddling_witnesses_owe_the_same_incident(deadline: i64, lower: i64, upper: i64)
    requires lower <= deadline < upper,
    ensures
        physical_step::report(physical_step::judgment(deadline, None), true, false) == Some(false),
        physical_step::judgment(deadline, Some((lower, upper))) == physical_step::judgment(deadline, None),
{
}


}
