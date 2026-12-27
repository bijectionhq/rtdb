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
    let fm = format_matches(found, expected);
    assert(fm <==> (found == expected));
    let lwf = lease_pending_well_formed(len, unique_len, max_page);
    assert(lwf <==> (len <= max_page && unique_len == len));
    let wco = writer_claim_older(claimed, epoch);
    assert(wco <==> (claimed < epoch));
    let scl = should_commit_log_tail(0);
    assert(scl == false);
    let srd = should_retire_disposed_payloads(true, true);
    assert(srd == false);
    let lkc = log_keys_conflict_ok(Some(epoch), epoch);
    assert(lkc == true);
    let ire = is_record_empty(true, true);
    assert(ire == true);
    let krs = keep_recorded_seal(true, false);
    assert(krs == false);
    let sdi = should_delete_before_install(true, false);
    assert(sdi == true);
    let hrl = has_retired_leases_to_write(true);
    assert(hrl == false);
    let wic = write_id_collides(true);
    assert(wic == true);
    let crs1 = classify_root_send(Some(true), false);
    assert(crs1 is Applied);
    let crs2 = classify_root_send(None, true);
    assert(crs2 is Unknown);
}

/// COLLECTION-STEPS-2: bounded drop windows reject pages strictly past capacity, and predecessor admission never skips journal checks for non-beginning segments.
fn drop_window_and_settlement_laws(len: usize, cap: usize, resumed: bool, more: bool) {
    let decision = window_overflow(len, cap);
    assert((decision is Oversized) <==> (len > cap));
    let sad = should_advance_drop_cursor(resumed, more);
    assert(sad == (resumed || more));
    let ape1 = admit_predecessor_extent(false, true, true, true);
    assert(ape1 is Invalid);
    let ape2 = admit_predecessor_extent(true, true, true, false);
    assert(ape2 is CheckJournal);
    let jls = judge_lost_settlement(true, false);
    assert(jls is Held);
    let bls = below_lost_step(true, false);
    assert(bls is Skip);
    let rwa = ready_write_action(false, false, false);
    assert(rwa is Conflict);
    let sec = sweep_error_cursor(true);
    assert(sec is SaveCursor);
    let rcs = retirement_cas_step(false, true, false, false, false, true);
    assert(rcs is Conflict);
    let srs = should_remember_settled_row(true);
    assert(srs == true);
    let nta = needs_tombstone_acknowledgement(false);
    assert(nta == true);
    let srr = seals_require_replace(true);
    assert(srr == false);
    let msj = may_settle_from_journal(true, false);
    assert(msj == false);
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
    let cms = claim_matches_seal(true, false);
    assert(cms == false);
    let jse = judge_swap_exclusive(true, true, true);
    assert(jse is Conflict);
    let ils = is_leased_swap_expiry(0);
    assert(ils == false);
    let scm = swap_claim_matches_owned(true, true, true, false);
    assert(scm == false);
    let mrs = missing_rooted_seal(true, true, true);
    assert(mrs == true);
    let isr = include_sealed_root(true, false);
    assert(isr == false);
    let lsr = lost_since_requires_probe(true, false, false, true);
    assert(lsr == false);
    let pbw = probe_bytes_within_limit(limit, limit);
    assert(pbw == true);
    let nlw = needs_lease_write(true);
    assert(nlw == false);
    let cnb = catalog_name_budget_exceeded(limit, limit);
    assert(cnb == false);
}

/// COLLECTION-STEPS-4: disposal progress never reports Gone while disposing children remain, and deadline selection preserves monotonicity.
fn disposal_and_audit_laws(a: i64, b: i64, live_len: usize, outgoing_len: usize) {
    let jdp1 = judge_disposed_progress(true, true);
    assert(jdp1 is RemainingChildren);
    let jdp2 = judge_disposed_progress(true, false);
    assert(jdp2 is Gone);
    let jde = judge_disposed_error(false, false, false, false);
    assert(jde is Propagate);
    let jdi = judge_damage_incident(false, false, true);
    assert(jdi is Ignore);
    let rmc = register_matches_cut(a as u64, a as u64, true);
    assert(rmc == true);
    let jbr = judge_birth_reference(true, true);
    assert(jbr is RefuseDirectly);
    let jcd = judge_condemned_deadline(false, true, true, true);
    assert(jcd is Ignore);
    let et = earliest_timestamp(Some(a), b);
    assert(et <= a && et <= b);
    let lt = later_timestamp(a, b);
    assert(lt >= a && lt >= b);
    let jsh = judge_stray_head(true, true);
    assert(jsh is Present);
    let sck = stray_candidate_kept(true, false);
    assert(sck == false);
    let mmb = member_missing_birth_record(true, false, true, true);
    assert(mmb == false);
    let ssr = should_stream_reach(true, true);
    assert(ssr == false);
    let frp = final_retirement_pending(false, 0);
    assert(frp == false);
    let lhp = lineage_holds_present(false, false, false, false);
    assert(lhp == false);
    let _ = next_disposal_micros(a, b);
    let _ = graph_member_entries(live_len, true, outgoing_len);
}

}
