#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/cell/src/custody_retirement/epoch_retirement/retired_cut.rs"]
mod retired_cut;
#[path = "../../../rust/crates/cell/src/custody_retirement/epoch_retirement/page.rs"]
mod retirement_page;
#[path = "../../../rust/crates/tx/src/transact/address_close/scan/page.rs"]
mod marker_scan_page;
#[path = "../../../rust/crates/tx/src/transact/address_close/marker/emission.rs"]
mod marker_emission;
#[path = "../../../rust/crates/tx/src/transact/address_close/presence_fold/admission.rs"]
mod presence_fold;
#[path = "../../../rust/crates/fold-persisted/src/store/epoch_presence/admission.rs"]
mod epoch_presence;
#[path = "../../../rust/crates/fold-persisted/src/store/epoch_index_backfill/admission.rs"]
mod epoch_index_backfill;
#[path = "../../../rust/crates/reclaim/src/erase.rs"]
mod production;
#[path = "../../../rust/crates/fold-persisted/src/store/closure_fence/admission.rs"]
mod closure_floor;
#[path = "../../../rust/crates/cell/src/custody_retirement/survivor_readiness/admission.rs"]
mod survivor_readiness;
#[path = "../../../rust/crates/tx/src/transact/address_close/settlement/admission.rs"]
mod settlement_admission;
#[path = "../../../rust/crates/fold-persisted/src/store/epoch_claim/decision.rs"]
mod epoch_claim_decision;

use vstd::prelude::*;

verus! {

fn a_raw_floor_uses_the_same_original_and_one_selected_report() {
    let current = closure_floor::admits_raw_basis(true, 7, 7);
    let retained = closure_floor::admits_raw_basis(true, 5, 7);
    let foreign = closure_floor::admits_raw_basis(false, 5, 7);
    let ahead = closure_floor::admits_raw_basis(true, 8, 7);
    assert(current && retained && !foreign && !ahead);

    let complete = closure_floor::authenticates_selected_floor(2, 4, 6, true, true, true);
    let later = closure_floor::authenticates_selected_floor(2, 4, 6, false, true, true);
    let wrong = closure_floor::authenticates_selected_floor(2, 4, 6, true, true, false);
    let foreign_report = closure_floor::authenticates_selected_floor(2, 4, 6, true, false, true);
    let later_observation = closure_floor::authenticates_selected_floor(2, 6, 6, true, true, true);
    assert(complete && !later && !wrong && !foreign_report && !later_observation);
}

fn only_retained_records_may_replay_the_old_survivor_format() {
    let new = settlement_admission::admits_selection_format(1, false);
    let replay = settlement_admission::admits_selection_format(0, true);
    let obsolete = settlement_admission::admits_selection_format(0, false);
    let unsupported = settlement_admission::admits_selection_format(2, true);
    assert(new && replay && !obsolete && !unsupported);
}

fn readmission_control_requires_both_bounds_of_the_root_point() {
    let exact = closure_floor::admits_readmission_control(true, true);
    let wider = closure_floor::admits_readmission_control(true, false);
    let earlier = closure_floor::admits_readmission_control(false, true);
    assert(exact && !wider && !earlier);
}

fn early_survivors_require_the_mounted_writer_and_the_exact_cut() {
    let unchanged = survivor_readiness::confirms_survivor_readiness(true, true, true);
    let successor = survivor_readiness::confirms_survivor_readiness(false, true, true);
    let foreign_cut = survivor_readiness::confirms_survivor_readiness(true, false, true);
    let unsigned = survivor_readiness::confirms_survivor_readiness(true, true, false);
    assert(unchanged && !successor && !foreign_cut && !unsigned);
}

fn a_survivor_settlement_requires_the_writer_at_both_cuts() {
    let unchanged = settlement_admission::retains_observed_writer(3, Some(3), Some(3));
    let stale = settlement_admission::retains_observed_writer(3, Some(3), Some(9));
    let substituted = settlement_admission::retains_observed_writer(9, Some(3), Some(9));
    let writerless = settlement_admission::retains_observed_writer(3, Some(3), None);
    assert(unchanged && !stale && !substituted && !writerless);
}

fn a_survivor_presenter_must_stand_by_the_observation_cut() {
    let exact = settlement_admission::admits_presentation(true, 3, 5, 6, 8);
    let future_writer = settlement_admission::admits_presentation(true, 9, 5, 6, 8);
    let future_claim = settlement_admission::admits_presentation(true, 3, 9, 6, 8);
    assert(exact && !future_writer && !future_claim);
}

fn compact_marker_retirement_requires_a_permanent_carrier_and_an_old_write() {
    let reentered = marker_emission::retires_compact_marker(true, true, true, 3, 5, 6);
    let later = marker_emission::retires_compact_marker(true, true, true, 3, 7, 6);
    let epoch = marker_emission::retires_compact_marker(false, true, true, 3, 5, 6);
    let foreign = marker_emission::retires_compact_marker(true, false, true, 3, 5, 6);
    assert(reentered && !later && !epoch && !foreign);
}

fn an_epoch_close_retires_only_a_compact_marker_owned_by_its_epoch() {
    use marker_emission::EpochCompactDisposition::{Keep, Pending, Retire};
    let closed = marker_emission::epoch_compact_disposition(true, true, Some(true), 2, 2, 3);
    let successor = marker_emission::epoch_compact_disposition(true, true, Some(false), 2, 4, 3);
    let unproven = marker_emission::epoch_compact_disposition(true, true, None, 2, 4, 3);
    let late = marker_emission::epoch_compact_disposition(true, true, Some(true), 2, 4, 3);
    assert(closed == Retire && successor == Keep && unproven == Pending && late == Pending);
}

fn a_prior_epoch_claim_is_discarded_only_after_its_close_is_serving_ready() {
    use epoch_claim_decision::PriorClaim::{Drop, Keep, Pending, WrongOwner};
    let settled = epoch_claim_decision::prior_claim(true, true, false);
    let pending = epoch_claim_decision::prior_claim(true, false, false);
    let live = epoch_claim_decision::prior_claim(false, true, true);
    let unrelated = epoch_claim_decision::prior_claim(false, true, false);
    assert(settled == Drop && pending == Pending && live == Keep && unrelated == WrongOwner);
}

fn predecessor_census_cannot_omit_an_elected_history_or_substitute_its_enrollment() {
    let empty = survivor_readiness::confirms_predecessor_census(0, None, false);
    let missing = survivor_readiness::confirms_predecessor_census(2, None, false);
    let incomplete = survivor_readiness::confirms_predecessor_census(2, Some(1), true);
    let substituted = survivor_readiness::confirms_predecessor_census(2, Some(2), false);
    let exact = survivor_readiness::confirms_predecessor_census(2, Some(2), true);
    assert(empty && !missing && !incomplete && !substituted && exact);
}

fn a_repeated_fact_close_requires_a_distinct_later_append_within_the_cut() {
    let distinct = marker_scan_page::admits_fact_followup(2, 20, 3, 20, 3);
    let same_append = marker_scan_page::admits_fact_followup(2, 20, 2, 20, 3);
    let future = marker_scan_page::admits_fact_followup(2, 20, 4, 20, 3);
    let earlier_instant = marker_scan_page::admits_fact_followup(2, 20, 3, 19, 3);
    assert(distinct && !same_append && !future && !earlier_instant);
}

fn a_partition_census_requires_its_own_nonempty_roster() {
    let local = marker_scan_page::admits_partition_native_census(true, true);
    let empty = marker_scan_page::admits_partition_native_census(false, true);
    let foreign = marker_scan_page::admits_partition_native_census(true, false);
    assert(local && !empty && !foreign);
}

fn a_retained_raw_basis_cannot_use_a_later_settlement() {
    let before = closure_floor::covers_closure_floor(true, 9, 8);
    let exact = closure_floor::covers_closure_floor(true, 9, 9);
    let later = closure_floor::covers_closure_floor(true, 9, 10);
    let foreign = closure_floor::covers_closure_floor(false, 9, 10);
    assert(!before && exact && later && !foreign);
}

fn a_marker_inventory_accepts_long_history_and_keeps_the_exact_end(total: usize)
    requires total >= 18,
{
    let start = marker_emission::marker_inventory_start(total, 4);
    let crosses_header = marker_emission::marker_inventory_start(17, 4);
    assert(start matches Some(offset) && offset as int + 4 == total);
    assert(crosses_header.is_none());
}

fn a_marker_key_cannot_extend_past_the_certified_suffix() {
    let exact = marker_emission::marker_key_frame(5, 5);
    let truncated = marker_emission::marker_key_frame(5, 4);
    assert(exact && !truncated);
}

fn a_marker_manifest_counts_actual_emissions() {
    let no_change = marker_emission::admits_marker_emission(1, 0, 0);
    let replaced = marker_emission::admits_marker_emission(1, 2, 2);
    let omitted = marker_emission::admits_marker_emission(1, 2, 1);
    assert(no_change && replaced && !omitted);
}

fn a_present_departure_marker_differs_from_an_absent_write() {
    let empty: &[u8] = &[];
    let departure = marker_emission::native_marker_value(Some(empty));
    let absent = marker_emission::native_marker_value(None);
    assert(departure && !absent);
}

fn a_claim_emission_is_one_signed_unit() {
    let enter = marker_emission::admits_native_claim_delta(1);
    let leave = marker_emission::admits_native_claim_delta(-1);
    let zero = marker_emission::admits_native_claim_delta(0);
    let multiple = marker_emission::admits_native_claim_delta(2);
    assert(enter && leave && !zero && !multiple);
}

fn a_presence_delta_requires_the_original_or_a_receipt() {
    use marker_emission::PresenceDisposition;
    let live = marker_emission::presence_disposition(true, true, false, false);
    let absent = marker_emission::presence_disposition(false, false, false, false);
    let substituted = marker_emission::presence_disposition(true, false, false, false);
    let contradictory = marker_emission::presence_disposition(true, true, true, true);
    let settled = marker_emission::presence_disposition(false, false, true, true);
    let unrelated = marker_emission::presence_disposition(false, false, true, false);
    assert(live == PresenceDisposition::Retire);
    assert(settled == PresenceDisposition::Settled);
    assert(absent == PresenceDisposition::Pending && substituted == PresenceDisposition::Pending
        && contradictory == PresenceDisposition::Pending && unrelated == PresenceDisposition::Pending);
}

fn a_presence_fold_needs_exact_membership_and_exact_total() {
    let exact = presence_fold::exact_fold(2, 3, 3, true, 8, 8);
    let omitted = presence_fold::exact_fold(2, 2, 3, true, 8, 8);
    let subtotal = presence_fold::exact_fold(2, 3, 3, true, 8, 9);
    assert(exact && !omitted && !subtotal);
}

fn a_folded_delta_must_still_belong_to_the_original_base_chain() {
    use presence_fold::{FoldedDeltaAdmission, admits_folded_delta};

    let input = FoldedDeltaAdmission {
        original: true,
        exact_membership: true,
        folded_through: true,
        exact_base: true,
        publication: 1,
        first: 2,
        folded: 3,
        base: 4,
    };
    let after_base = admits_folded_delta(FoldedDeltaAdmission { folded: 5, ..input });
    let replaced = admits_folded_delta(FoldedDeltaAdmission { exact_base: false, ..input });
    let other_original = admits_folded_delta(FoldedDeltaAdmission { original: false, ..input });
    let exact = admits_folded_delta(input);
    assert(exact && !after_base && !replaced && !other_original);
}

fn retiring_folded_presence_removes_its_signed_sum() {
    let entering = presence_fold::corrected_count(8, 1);
    let leaving = presence_fold::corrected_count(8, -1);
    let no_change = presence_fold::corrected_count(8, 0);
    let overflow = presence_fold::corrected_count(i64::MAX, -1);
    assert(entering == Some(7) && leaving == Some(9) && no_change == Some(8) && overflow.is_none());
}

fn presence_reuse_drops_only_a_settled_predecessor_of_the_same_address() {
    use epoch_presence::PriorPresence;
    let live = epoch_presence::prior_presence(true, 3, 3, false);
    let retired = epoch_presence::prior_presence(true, 3, 4, true);
    let pending = epoch_presence::prior_presence(true, 3, 4, false);
    let foreign = epoch_presence::prior_presence(false, 3, 4, true);
    let regress = epoch_presence::prior_presence(true, 4, 3, true);
    assert(live == PriorPresence::Keep && retired == PriorPresence::Drop);
    assert(pending == PriorPresence::Refuse && foreign == PriorPresence::Refuse && regress == PriorPresence::Refuse);
}

fn epoch_cleanup_requires_the_exact_settlement() {
    let physical = epoch_presence::permits_owned_cleanup(true, true);
    let unsettled = epoch_presence::permits_owned_cleanup(true, false);
    let inline_close = epoch_presence::permits_owned_cleanup(false, true);
    assert(physical && !unsettled && !inline_close);
}

fn a_material_backfill_cannot_discard_its_epoch_owner() {
    let ordinary = epoch_presence::permits_unenrolled_rewrite(false, false);
    let metadata = epoch_presence::permits_unenrolled_rewrite(true, true);
    let material = epoch_presence::permits_unenrolled_rewrite(true, false);
    assert(ordinary && metadata && !material);
}

fn an_original_event_witness_requires_one_exact_event_write() {
    let exact = marker_emission::admits_original_event(1, true);
    let duplicate = marker_emission::admits_original_event(2, true);
    let omitted = marker_emission::admits_original_event(0, true);
    let substituted = marker_emission::admits_original_event(1, false);
    assert(exact && !duplicate && !omitted && !substituted);
}

fn a_backfilled_departure_needs_both_original_events() {
    let entered = epoch_index_backfill::admits_historical_marker(2, 4, false, false);
    let departed = epoch_index_backfill::admits_historical_marker(2, 4, true, true);
    let unbound = epoch_index_backfill::admits_historical_marker(2, 4, true, false);
    let future = epoch_index_backfill::admits_historical_marker(4, 4, true, true);
    assert(entered && departed && !unbound && !future);
}

fn an_empty_marker_scan_is_terminal_only() {
    let exhausted = marker_scan_page::admits_marker_scan_page(0, false, false);
    let nonterminal = marker_scan_page::admits_marker_scan_page(0, true, true);
    assert(exhausted && !nonterminal);
}

fn a_marker_scan_continuation_needs_the_exact_last_key() {
    let exact = marker_scan_page::admits_marker_scan_page(32, true, true);
    let substituted = marker_scan_page::admits_marker_scan_page(32, true, false);
    assert(exact && !substituted);
}

fn dispatch_retirement_requires_an_exhausted_page_and_no_later_close() {
    let finished = marker_scan_page::retires_native_dispatch(true, false);
    let partial = marker_scan_page::retires_native_dispatch(false, false);
    let queued = marker_scan_page::retires_native_dispatch(true, true);
    assert(finished && !partial && !queued);
}

fn native_route_completion_requires_exact_effects_across_every_page() {
    let local = marker_scan_page::covers_native_contributor(true, false);
    let external = marker_scan_page::covers_native_contributor(true, true);
    let absent_proof = marker_scan_page::covers_native_contributor(false, false);
    let first = marker_scan_page::preserves_native_coverage(false, false, local);
    let uncovered_prefix = marker_scan_page::preserves_native_coverage(true, false, local);
    let uncovered_page = marker_scan_page::preserves_native_coverage(true, true, external);
    let continuing = marker_scan_page::publishes_native_completion(false, first);
    let finished = marker_scan_page::publishes_native_completion(true, first);
    let finished_uncovered = marker_scan_page::publishes_native_completion(true, uncovered_prefix);
    assert(local && !external && !absent_proof && first && !uncovered_prefix && !uncovered_page
        && !continuing && finished && !finished_uncovered);
}

fn native_roster_readback_uses_the_same_original_and_a_later_publication() {
    let exact = marker_scan_page::admits_native_completion_observation(true, true, 11, 12, 12, true);
    let foreign = marker_scan_page::admits_native_completion_observation(true, false, 11, 12, 12, true);
    let same_order = marker_scan_page::admits_native_completion_observation(true, true, 11, 11, 12, true);
    let later = marker_scan_page::admits_native_completion_observation(true, true, 11, 13, 12, true);
    let other_input = marker_scan_page::admits_native_completion_observation(true, true, 11, 12, 12, false);
    assert(exact && !foreign && !same_order && !later && !other_input);
}

fn fact_retirement_reader_key_must_advance(prior: &[u8; 32]) {
    let duplicate = retirement_page::advances_retirement_reader_key(prior, prior);
    assert(!duplicate);
}

fn retirement_pages_require_a_positive_cut_in_the_presenting_incarnation(written: u64) {
    let foreign = retired_cut::retirement_presenter_cut_matches(false, written);
    let empty = retired_cut::retirement_presenter_cut_matches(true, 0);
    assert(!foreign);
    assert(!empty);
}

fn retirement_pages_refuse_a_different_request_or_census() {
    let moved_writer = retirement_page::confirms_retirement_page(false, true, true);
    let changed_seal = retirement_page::confirms_retirement_page(true, true, false);
    assert(!moved_writer);
    assert(!changed_seal);
}

fn a_retirement_census_cannot_finish_on_a_proper_prefix(prior: u64, size: u64, total: u64)
    requires (prior as int) + (size as int) < (total as int),
{
    let truncated = retirement_page::page_end(prior, size, total, true);
    assert(truncated.is_none());
}

fn a_retirement_census_cannot_deliver_a_mismatched_last_page() {
    let prefix = retirement_page::admits_retirement_inventory(false, false);
    let mismatch = retirement_page::admits_retirement_inventory(true, false);
    let complete = retirement_page::admits_retirement_inventory(true, true);
    assert(prefix && !mismatch && complete);
}

fn a_mounted_epoch_terminal_requires_the_same_writer_and_close() {
    let changed_writer = retirement_page::confirms_mounted_epoch_terminal(false, true);
    let changed_close = retirement_page::confirms_mounted_epoch_terminal(true, false);
    let exact = retirement_page::confirms_mounted_epoch_terminal(true, true);
    assert(!changed_writer && !changed_close && exact);
}

fn a_mounted_epoch_terminal_requires_every_route_to_end(complete: usize, total: usize)
    requires 0 < complete < total,
{
    let active = retirement_page::completes_epoch_route_roster(true, total, total);
    let missing = retirement_page::completes_epoch_route_roster(false, complete, total);
    let exact = retirement_page::completes_epoch_route_roster(false, total, total);
    assert(!active && !missing && exact);
}

fn a_retirement_terminal_requires_exhaustion_and_the_original_inventory(seen: u64) {
    let incomplete = retirement_page::completes_retirement_census(false, seen, seen, true);
    let wrong = retirement_page::completes_retirement_census(true, seen, seen, false);
    assert(!incomplete);
    assert(!wrong);
}

fn a_lagging_follower_refuses_touching_reads_at_the_deadline() {
    let withheld = production::should_withhold(9, 8, 9, 500, 500, false);
    assert(withheld);
}

fn inherited_erase_stops_at_the_fork_cut(bound: u64, fork_at: u64, position: u64) {
    let inherited = production::inherited_bound(bound, fork_at);
    assert(position < inherited <==> position <= fork_at && position < bound);
}

fn rearm_never_advances_the_deadline_towards_the_reader(previous: i64, candidate: i64) {
    let updated = production::rearm_due(previous, candidate);
    assert(updated >= previous);
}

fn the_late_cas_does_not_confirm() {
    let accepted = production::arm_timely(501, 500_000_000);
    assert(!accepted);
}

fn stale_and_tainted_publications_are_refused() {
    let stale = production::classify_publication(7, 6, false);
    let tainted = production::classify_publication(7, 7, true);
    assert(stale is Stale);
    assert(tainted is Tainted);
}

fn rotation_precedes_its_receipt() {
    let same_position = production::receipt_is_after_rotation(3, 5, 5);
    assert(!same_position);
    let later = production::receipt_is_after_rotation(3, 5, 6);
    assert(later);
}

fn later_successor_close_can_census_a_smaller_retired_cut(closed: u64, observed: u64, retired: u64)
    requires 0 < retired < closed <= observed,
{
    let admitted = retired_cut::successor_close_covers(true, true, closed, observed, retired);
    assert(admitted);
}

fn predecessor_census_refuses_a_foreign_scope_or_a_missing_cut(
    same_presenter: bool, distinct_predecessor: bool, closed: u64, observed: u64, retired: u64,
)
    requires !same_presenter || !distinct_predecessor || closed > observed || retired == 0,
{
    let admitted = retired_cut::successor_close_covers(same_presenter, distinct_predecessor, closed, observed, retired);
    assert(!admitted);
}

fn recovered_census_keeps_the_closing_store_cut_and_the_older_cut_distinct(
    same_original: bool, distinct_predecessor: bool, close: u64,
    observed: u64, closing_retirement: u64, predecessor_retirement: u64,
)
    requires 0 < predecessor_retirement < close <= observed,
{
    let closing = retired_cut::retired_cut_covers(same_original, close, observed, closing_retirement);
    let predecessor = retired_cut::successor_close_covers(
        same_original, distinct_predecessor, close, observed, predecessor_retirement,
    );
    assert((closing && predecessor)
        == (same_original && distinct_predecessor && observed == closing_retirement));
}

}
