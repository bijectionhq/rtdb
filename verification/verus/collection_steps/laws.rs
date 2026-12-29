// Composition laws over the collection and reclaim-ledger pure step modules.
use crate::disposal_plan::{
    BirthRefAction, CondemnedVerdict, DamageAction, DisposedErrorKind, DisposedOutcome, StrayHeadVerdict,
    earliest_timestamp, graph_member_entries, judge_birth_reference,
    judge_condemned_deadline, judge_damage_incident, judge_disposed_error, judge_disposed_progress,
    judge_stray_head, later_timestamp, lineage_holds_present, member_missing_birth_record,
    next_disposal_micros, register_matches_cut, should_stream_reach, stray_candidate_kept,
};
use crate::drop_step::{RecordAttempt, RecordConflict, retirement_cas_step, seal_write_step};
use crate::key_step::{
    RootSend, format_matches, has_retired_leases_to_write, is_record_empty,
    keep_recorded_seal, root_send_step, should_commit_log_tail,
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

/// COLLECTION-STEPS-1: a record is accepted only in the expected wire format, and each row is written only where there is something to say.
fn ledger_key_and_format_guards(found: u8, expected: u8, epoch: u64, claimed: u64) {
    let fm = format_matches(found, expected);
    assert(fm <==> (found == expected));
    let wco = writer_claim_older(claimed, epoch);
    assert(wco <==> (claimed < epoch));
    let scl = should_commit_log_tail(0);
    assert(scl == false);
    let srd = should_retire_disposed_payloads(true, true);
    assert(srd == false);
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
    let applied = root_send_step::<u8>(Ok(true));
    assert(applied == Ok(RootSend::Applied));
    let refused = root_send_step::<u8>(Ok(false));
    assert(refused == Ok(RootSend::Refused));
    let lost = root_send_step(Err((true, found)));
    assert(lost == Ok(RootSend::Unknown));
    let failed = root_send_step(Err((false, found)));
    assert(failed == Err(found));
}

/// COLLECTION-STEPS-2: a retirement that cannot join its stored row conflicts.
fn retirement_write_laws() {
    let rcs = retirement_cas_step(RecordAttempt::Incompatible);
    assert(rcs is Err);
    let lost = retirement_cas_step(RecordAttempt::LostRace);
    assert(lost == Ok(None));
    let unchanged = retirement_cas_step(RecordAttempt::Unchanged(1));
    assert(unchanged == Ok(Some(true)));
    let reuse = seal_write_step(true, true);
    assert(reuse == Ok(false));
    let replace = seal_write_step(true, false);
    assert(replace == Ok(true));
    let conflict = seal_write_step(false, true);
    assert(conflict == Err(RecordConflict));
    let changed_conflict = seal_write_step(false, false);
    assert(changed_conflict == Err(RecordConflict));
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
    let lhp = lineage_holds_present(false, false, false, false);
    assert(lhp == false);
    let _ = next_disposal_micros(a, b);
    let _ = graph_member_entries(live_len, true, outgoing_len);
}

}
