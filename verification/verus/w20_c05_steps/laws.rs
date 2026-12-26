//! Composition laws for the decisions used by the six production callers.

use vstd::prelude::*;
use crate::{array_step, operator_step, physical_step, score_step};
use crate::{answer_step, reply_step};
use crate::{census_step, named_rows};

verus! {

/// Every inheritance horizon that covers the restored marker covers the surviving prefix too.
fn undo_preserves_inheritance(marker: reply_step::Endpoint, cap: reply_step::Endpoint, expected: Option<bool>, end: Option<u64>) {
    let accepted = reply_step::undo_fits(marker, cap, expected, true);
    let includes_marker = reply_step::within_inheritance(marker.position, end);
    let includes_cap = reply_step::within_inheritance(cap.position, end);
    assert(accepted && includes_marker ==> includes_cap);
    assert(accepted ==> marker.time == cap.time && marker.valid && cap.valid);
    assert(accepted ==> expected != Some(false));
}

fn a_marker_above_its_cap_states_its_position(marker: Option<u64>, cap: Option<u64>) {
    let undone = reply_step::spans_undone(marker, cap, true, true);
    let recorded = answer_step::outcome_position(marker, true, true);
    assert(undone ==> recorded && cap is Some);
}

fn what_lies_above_a_record_is_past_the_empty_cut(at: u64, later: u64, digest: usize) {
    let recorded = answer_step::outcome_position(Some(at), true, true);
    let frame = reply_step::names_frame(digest, recorded);
    let needs_seal = reply_step::needs_exact_seal(false, true, false, later);
    assert(frame && at < later ==> at > 0 && needs_seal);
}

fn each_reported_slot_preserves_its_receipt(queries: usize, answers: usize, work: usize, index: usize, described: Option<bool>) {
    let whole = reply_step::page_is_whole(queries, answers, 1, 32, true, work);
    if whole && index < answers {
        let slot = if index < work { Some(index) } else { None };
        let route = reply_step::answer_work(described, true, slot);
        assert(route is Invalid <==> described is None);
        assert(!(route is Unreported));
        if let reply_step::AnswerWork::Check(original, plan) = route {
            assert(original == index && original < queries);
            assert(plan <==> described == Some(false));
        }
    }
}

fn every_reported_answer_gets_one_work_receipt(queries: usize, answers: usize, work: usize, version: u32, digest: usize) {
    let whole = reply_step::page_is_whole(queries, answers, version, digest, true, work);
    assert(whole ==> work == answers && answers == queries);
}

fn an_order_key_is_found_again_behind_the_partition(partition: usize, index: usize) {
    if let Some(position) = partition.checked_add(index) {
        let slot = physical_step::order_slot(position, partition);
        assert(slot == Some(index));
    }
}

fn a_new_segment_lies_outside_its_own_red_zone() {
    let (reserve, segment) = physical_step::stack_growth();
    assert(0 < reserve < segment);
    assert(segment - reserve == 15 * reserve);
}

fn replay_cannot_evaluate_a_temporal_bound(stored: bool, plain: bool, predicates: usize, valid: bool, system: bool) {
    let eligible = physical_step::scan_candidate(stored, plain, predicates);
    let source = if eligible {
        physical_step::ReplaySource::CandidateScan { valid_literal: valid, system_literal: system }
    } else {
        physical_step::ReplaySource::Other
    };
    let answer = physical_step::reread::<usize>(source);
    assert(answer == physical_step::Replay::Answer(stored && plain && predicates == 0 && valid && system));
}

/// The server never makes an empty queue and never opens a connection that can call nothing.
proof fn an_admitted_operator_can_be_served()
    ensures operator_step::waiting() > 0, operator_step::open_calls() > 0,
{
}

/// A reader may limit a prefix again and in any order.
proof fn a_prefix_of_a_prefix_is_a_prefix(one: int, other: int, len: int)
    ensures
        array_step::shorter(one, array_step::shorter(other, len)) == array_step::shorter(array_step::shorter(one, other), len),
        array_step::shorter(one, len) <= len,
{
}

/// An index that lies in some array is never taken for one that lies in none.
proof fn an_index_within_an_array_names_a_place(index: int, len: usize)
    requires 0 <= index < len,
    ensures array_step::is_place(index),
{
}

/// Expiry pages resume at the smallest extension of the last key.
fn a_page_never_begins_at_the_last_key_again(last: Vec<u8>) {
    let ghost before = last@;
    let next = census_step::key_after(last);
    assert(next@.len() == before.len() + 1);
    assert(next@ != before);
    assert(next@[before.len() as int] == 0u8);
    assert(forall|i: int| 0 <= i < before.len() ==> #[trigger] next@[i] == before[i]);
}

/// A whole-row erase needs a newer visible write even when the version mask is clear.
fn a_counter_needs_an_unmasked_version(ended: named_rows::Ended, reflected: u64, version: u64, masked: Option<bool>) {
    let shown = census_step::is_unheld(masked);
    let live = named_rows::counted_row_stands(ended, reflected, version, shown);
    let held = named_rows::retains_name(Some(live));
    assert(!held <==> (masked == Some(false) && (ended is Whole ==> reflected < version)));
}

/// A prefix collision cannot discharge a group with several places.
fn a_group_needs_an_unambiguous_place(places: usize, unique: Option<bool>, same: bool, masked: Option<bool>) {
    let alone = census_step::is_one_place(places);
    let told = census_step::tells_place(unique);
    let at_place = named_rows::identifies_place(alone, told, same);
    let live = at_place && census_step::is_unheld(masked);
    let held = named_rows::retains_name(Some(live));
    assert(!held <==> (masked == Some(false) && (places == 1 || (unique == Some(true) && same))));
}

/// A missing listing never provides an exclusion for a live expiry entry.
fn missing_expiry_evidence_cannot_release_an_entry(live: usize) {
    let unread = census_step::holds_unread(false, live);
    let unrooted = census_step::holds_without_root(live);
    let may_reach = census_step::may_reach(None);
    let asked = named_rows::asks_live_end(None);
    let held = named_rows::retains_name(None);
    assert(unread == unrooted && (live > 0 ==> unread));
    assert(may_reach && asked && held);
}

/// An earlier unaccounted expiry entry cannot be skipped in favour of a later incident.
fn the_first_missing_end_blocks_the_page(entries: &[named_rows::NamedEnd], Ghost(i): Ghost<int>)
    requires 0 <= i < entries@.len(), entries@[i].asked, !entries@[i].left@.contains(entries@[i].at),
{
    let hit = named_rows::holds_erase(entries);
    assert(!named_rows::may_stay(entries@[i]));
    assert(hit matches Some(at) && at <= i);
}

/// Sharing a scorer never costs more than binding it, also where a length does not hold the sum.
proof fn a_shared_scorer_costs_no_more_than_a_new_one(probe: nat)
    ensures
        score_step::within_length(score_step::entry_size(probe as int))
            <= score_step::within_length(score_step::scorer_size(probe as int)),
{
}

/// A longer query never reserves less.
proof fn a_longer_probe_reserves_no_less(probe: int, longer: int)
    requires probe <= longer,
    ensures
        score_step::within_length(score_step::scorer_size(probe)) <= score_step::within_length(score_step::scorer_size(longer)),
{
}

}
