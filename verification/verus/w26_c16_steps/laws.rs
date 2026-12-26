//! Consequences of composing the decisions in each production caller.

use crate::{certificate_step, control_entries_step, spans_step, stage_rights_step, vacant_step};
use vstd::prelude::*;

verus! {

fn the_cap_tag_announces_exactly_the_extra_word(cap: Option<(u64, i64, Option<i64>)>) {
    let (tag, fields) = crate::place_census_step::cap_fields(cap);
    assert(tag == 0 <==> fields is None);
    assert(tag == 1 <==> (fields matches Some((_, None))));
    assert(tag == 2 <==> (fields matches Some((_, Some(_)))));
    assert(fields is Some <==> cap is Some);
}

proof fn a_fresh_request_cannot_skip_the_roster(certified: bool, budget: u128)
    requires control_entries_step::mode(certified, false) is Some,
    ensures control_entries_step::refresh(Some(control_entries_step::reusable(None, budget))),
{
}

proof fn an_expired_entry_cannot_become_usable_again(age: u128, later: u128, budget: u128)
    requires age <= later, !control_entries_step::reusable(Some(age), budget),
    ensures control_entries_step::refresh(Some(control_entries_step::reusable(Some(later), budget))),
{
}


proof fn a_plain_reply_never_uses_an_owner_certificate(owner: bool, scan: bool)
    ensures certificate_step::plain(owner, scan) <==>
        certificate_step::route(owner, scan) is Frame,
{
}

proof fn a_scan_cannot_downgrade_to_plain_evidence()
    ensures
        !certificate_step::plain(false, true),
        certificate_step::route(false, true) is Downgrade,
{
}

proof fn a_shared_window_selects_exactly_the_skipped_prefix_remainder(first: usize, end: usize, count: usize, i: usize)
    ensures
        (spans_step::window(first, end, count).0 <= i < spans_step::window(first, end, count).1)
            <==> (first <= i < end && i < count),
{
}

proof fn empty_footprints_have_no_work(first: usize, end: usize, writes: usize)
    ensures
        spans_step::window(first, end, 0) == (0usize, 0usize),
        !spans_step::intersects(0, writes),
{
}

proof fn only_a_taken_slot_can_replay<R, V>(slot: vacant_step::Lookup<R, V>)
    ensures vacant_step::taken_receipt_spec(slot) is Some <==> slot is Taken,
{
    match slot {
        vacant_step::Lookup::Taken(_) => {},
        vacant_step::Lookup::Vacant(_) => {},
    }
}

fn a_retained_refusal_is_not_a_miss(reason: u64) {
    let slot: vacant_step::Lookup<Result<u64, u64>, ()> = vacant_step::Lookup::Taken(Err(reason));
    let held = vacant_step::taken_receipt(slot);
    assert(held == Some(Err(reason)));
}

proof fn a_binding_alone_requires_stage_review<T>(write: T, bindings: usize)
    requires bindings > 0,
    ensures stage_rights_step::selected(stage_rights_step::names(0, bindings), write) == Some(write),
{
}

proof fn swapping_units_and_bindings_preserves_selection<T>(units: usize, bindings: usize, write: T)
    ensures stage_rights_step::selected(stage_rights_step::names(units, bindings), write)
        == stage_rights_step::selected(stage_rights_step::names(bindings, units), write),
{
}

}
