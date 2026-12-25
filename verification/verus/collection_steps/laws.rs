// Composition laws over the collection and reclaim-ledger pure step modules.
use crate::disposal_plan::{
    BirthRefAction, CondemnedVerdict, DamageAction, DisposedErrorKind, DisposedOutcome, StrayHeadVerdict,
    earliest_timestamp, final_retirement_pending, graph_member_entries, judge_birth_reference,
    judge_condemned_deadline, judge_damage_incident, judge_disposed_error, judge_disposed_progress,
    judge_stray_head, later_timestamp, lineage_holds_present, member_missing_birth_record,
    next_disposal_micros, register_matches_cut, should_stream_reach, stray_candidate_kept,
};
use crate::drop_step::{
    BelowLostStep, LostSettlement, PredecessorAdmit, ReadyWriteAction, RecordCasOutcome, SweepErrorAction,
    WindowDecision, admit_predecessor_extent, below_lost_step, judge_lost_settlement,
    may_settle_from_journal, needs_tombstone_acknowledgement, ready_write_action, retirement_cas_step,
    seals_require_replace, should_advance_drop_cursor, should_remember_settled_row, sweep_error_cursor,
    window_overflow,
};
use crate::key_step::{
    RootSendReply, classify_root_send, format_matches, has_retired_leases_to_write, is_record_empty,
    keep_recorded_seal, lease_pending_well_formed, log_keys_conflict_ok, should_commit_log_tail,
    should_delete_before_install, should_retire_disposed_payloads, write_id_collides, writer_claim_older,
};
use crate::ring_step::{
    SwapDiscardCheck, accumulate_candidate_bytes, add_collected_counts, admit_entry_budget,
    catalog_name_budget_exceeded, claim_matches_seal, include_sealed_root, is_leased_swap_expiry,
    judge_swap_exclusive, lost_since_requires_probe, missing_rooted_seal, needs_lease_write,
    probe_bytes_within_limit, saturating_micros, swap_claim_matches_owned,
};
use vstd::prelude::*;

verus! {

/// COLLECTION-STEPS-1: a lease row's pending segments and wire format are accepted only when every bound and invariant holds.
fn ledger_key_and_format_guards(found: u8, expected: u8, len: usize, unique_len: usize, max_page: usize, epoch: u64, claimed: u64) {
    assert(format_matches(found, expected) <==> (found == expected));
    assert(lease_pending_well_formed(len, unique_len, max_page) <==> (len <= max_page && unique_len == len));
    assert(writer_claim_older(claimed, epoch) <==> (claimed < epoch));
    assert(should_commit_log_tail(0) == false);
    assert(should_retire_disposed_payloads(true, true) == false);
    assert(log_keys_conflict_ok(Some(epoch), epoch) == true);
    assert(is_record_empty(true, true) == true);
    assert(keep_recorded_seal(true, false) == false);
    assert(should_delete_before_install(true, false) == true);
    assert(has_retired_leases_to_write(true) == false);
    assert(write_id_collides(true) == true);
    assert(classify_root_send(Some(true), false) is Applied);
    assert(classify_root_send(None, true) is Unknown);
}

/// COLLECTION-STEPS-2: bounded drop windows evict overflow strictly past capacity, and predecessor admission never skips journal checks for non-beginning segments.
fn drop_window_and_settlement_laws(len: usize, cap: usize, overflow: usize) {
    let decision = window_overflow(len, cap);
    assert((decision is PopOverflow) <==> (len > cap));
    assert(should_advance_drop_cursor(overflow, false) == false);
    assert(admit_predecessor_extent(false, true, true, true) is Invalid);
    assert(admit_predecessor_extent(true, true, true, false) is CheckJournal);
    assert(judge_lost_settlement(true, false) is Held);
    assert(below_lost_step(true, false) is Skip);
    assert(ready_write_action(false, false, false) is Conflict);
    assert(sweep_error_cursor(true) is SaveCursor);
    assert(retirement_cas_step(false, true, false, false, false, true) is Conflict);
    assert(should_remember_settled_row(true) == true);
    assert(needs_tombstone_acknowledgement(false) == true);
    assert(seals_require_replace(true) == false);
    assert(may_settle_from_journal(true, false) == false);
}

/// COLLECTION-STEPS-3: entry budgets, byte sums, and microsecond clamping never overflow, and ring-scoped claims require a matching seal.
fn ring_budget_and_seal_laws(held: usize, additional: usize, limit: usize, raw: u128, total: u64, bytes: u64) {
    let budgeted = admit_entry_budget(held, additional, limit);
    assert(budgeted matches Some(n) ==> n <= limit && n as int == held as int + additional as int);
    let clamped = saturating_micros(raw);
    assert(clamped >= 0i64);
    let summed = accumulate_candidate_bytes(total, bytes);
    assert(summed matches Some(s) ==> s as int == total as int + bytes as int);
    let counts = add_collected_counts(held, additional, 0, 0);
    assert(counts.0 == held && counts.1 == additional);
    assert(claim_matches_seal(true, false) == false);
    assert(judge_swap_exclusive(true, true, true) is Conflict);
    assert(is_leased_swap_expiry(0) == false);
    assert(swap_claim_matches_owned(true, true, true, false) == false);
    assert(missing_rooted_seal(true, true, true) == true);
    assert(include_sealed_root(true, false) == false);
    assert(lost_since_requires_probe(true, false, false, true) == false);
    assert(probe_bytes_within_limit(limit, limit) == true);
    assert(needs_lease_write(true) == false);
    assert(catalog_name_budget_exceeded(limit, limit) == false);
}

/// COLLECTION-STEPS-4: disposal progress never reports Gone while disposing children remain, and deadline selection preserves monotonicity.
fn disposal_and_audit_laws(a: i64, b: i64, live_len: usize, outgoing_len: usize) {
    assert(judge_disposed_progress(true, true) is RemainingChildren);
    assert(judge_disposed_progress(true, false) is Gone);
    assert(judge_disposed_error(false, false, false, false) is Propagate);
    assert(judge_damage_incident(false, false, true) is Ignore);
    assert(register_matches_cut(a as u64, a as u64, true) == true);
    assert(judge_birth_reference(true, true) is RefuseDirectly);
    assert(judge_condemned_deadline(false, true, true, true) is Ignore);
    assert(earliest_timestamp(Some(a), b) <= a && earliest_timestamp(Some(a), b) <= b);
    assert(later_timestamp(a, b) >= a && later_timestamp(a, b) >= b);
    assert(judge_stray_head(true, true) is Present);
    assert(stray_candidate_kept(true, false) == false);
    assert(member_missing_birth_record(true, false, true, true) == false);
    assert(should_stream_reach(true, true) == false);
    assert(final_retirement_pending(false, 0) == false);
    assert(lineage_holds_present(false, false, false, false) == false);
    let _ = next_disposal_micros(a, b);
    let _ = graph_member_entries(live_len, true, outgoing_len);
}

}
