//! Cross-step invariants over the writer, flush and restore pipeline step modules.

use crate::flush_plan;
use crate::restore_evidence_step as evidence;
use crate::restore_plan;
use crate::writer_plan;
use vstd::prelude::*;

verus! {

/// A waiting derived publication forces a finishing cut to drain,
/// and a failed cut step never keeps a next task or skips failure recovery.
fn a_waiting_publication_forces_cut_drain(
    requested: writer_plan::CutSchedule, is_handoff: bool, is_advance: bool, has_next_task: bool,
) {
    let free = writer_plan::step_cut_schedule(true, requested);
    assert(free == requested);
    let queued = writer_plan::step_cut_schedule(false, requested);
    assert(queued is Drain);
    let probe = writer_plan::probe_trim_successor(queued);
    assert(!probe);
    let waiting = writer_plan::publication_wait::<u64>(Ok(()), true);
    assert(waiting == Ok(true));
    let refused = writer_plan::publication_wait(Err(1u64), true);
    assert(refused == Err(1u64));
    let failed = writer_plan::cut_effects(is_handoff, is_advance, has_next_task, false);
    assert(!failed.keep_task && failed.recover_after_failure);
}

/// An unsettled prefix refuses settled maintenance, answers `None` for a job root,
/// still admits immediate work, and schedules no idle flush cut.
fn an_unsettled_prefix_never_dispatches_settled_maintenance(cut_active: bool, nonzero_max_age: bool) {
    let req = writer_plan::admit_maintenance_step(writer_plan::MaintenanceClass::SettledRequired, false);
    let job = writer_plan::admit_maintenance_step(writer_plan::MaintenanceClass::JobRoot, false);
    let imm = writer_plan::admit_maintenance_step(writer_plan::MaintenanceClass::Immediate, false);
    assert(req is RefuseUnsettled && job is ReplyNone && imm is Dispatch);
    let idle = writer_plan::allows_idle_cut(cut_active, nonzero_max_age, false);
    assert(!idle);
}

fn skipping_reload_requires_a_decoded_non_trust_entry(rereads: bool, trust_only: Option<bool>) {
    let reload = writer_plan::needs_writer_fold_reload(rereads, trust_only);
    assert(!reload <==> !rereads && trust_only == Some(false));
}

fn receipt_reuse_requires_the_original_evidence(
    read_cut: bool, has_key: bool, generation: bool, durable: bool, ledger_cut: bool,
    committed: bool, published: bool,
) {
    let read = writer_plan::reuse_receipt_read(read_cut, has_key);
    let ledger = writer_plan::retry_ledger_matches(generation, durable, ledger_cut);
    let visible = writer_plan::horizon_visible(committed, published);
    assert(read ==> read_cut && has_key);
    assert(ledger ==> generation && durable && ledger_cut);
    assert(visible ==> committed && published);
}

/// On a settled prefix the age limit controls the idle timer independently of byte pressure.
fn settled_cut_triggers_are_independent(active: bool, max_age_nanos: u128, pressure: bool) {
    let idle = writer_plan::allows_idle_cut(active, max_age_nanos != 0, true);
    let bytes = writer_plan::settled_bytes_due(!active, pressure);
    assert(idle <==> !active && max_age_nanos > 0);
    assert(bytes <==> !active && pressure);
}

/// After collecting the report, compare both epochs with the authority captured before the read.
fn collection_requires_the_original_authority(
    captured: u64, current: u64, reported: u64, seat_live: bool,
) {
    let publish = flush_plan::collection_report_still_current(
        current == captured, reported == captured, !seat_live,
    );
    assert(publish <==> seat_live && current == captured && reported == captured);
}

/// Without live rows or batch times no flush cut is due even for a park trigger,
/// and committing a cut as unmoved requires its pending tip, basis, and erase mark to agree.
fn a_flush_without_live_work_is_never_due(
    is_park: bool, policy_due: bool, bytes_due: bool, forced: bool, basis_matches: bool, erasure_current: bool,
) {
    let live = flush_plan::has_live_work(true, true);
    assert(!live);
    let due = flush_plan::flush_due_now(live, is_park, policy_due, bytes_due, forced);
    let unmoved = flush_plan::commit_cut_unmoved(false, basis_matches, erasure_current);
    assert(!due);
    assert(!unmoved);
}

/// Rewind records require masking and committed pages hold exactly one record.
/// The unreadable answer floor covers the restore position and any floor raise.
fn a_restore_record_and_floor_keep_their_bounds(
    same_through: bool, same_root: bool, same_previous: bool,
    same_segment: bool, same_lsn: bool,
    restored: u64, raised: u64,
) {
    let rewind = restore_plan::rewind_record_valid(false, same_through, same_root, same_previous);
    let page = restore_plan::committed_page_valid(same_segment, same_lsn, 0);
    assert(!rewind);
    let recorded = restore_plan::unscoped_head_shows_restore(restored, restored);
    assert(recorded);
    assert(!page);
    let floor = restore_plan::unreadable_answer_floor(restored, raised);
    assert(floor >= restored && floor >= raised);
}

/// The marker version and cap identify the restore, but only the marker LSN bounds its source.
fn receipt_coordinates_require_the_exact_source_end(
    marker_version: u64, cap: u64, marker_lsn: u64, at: u64, position: u64, through: u64,
) {
    let coordinates = evidence::marker_coordinates(marker_version, cap, at, position);
    let source_matches = match evidence::source_end(marker_lsn) {
        Some(last) => last == through,
        None => false,
    };
    assert((coordinates && source_matches) <==>
        marker_version == at && cap == position && through as int + 1 == marker_lsn);
}

/// A receipt needs a scope even when the request leaves the time open.
fn a_receipt_answers_only_its_scoped_cut(
    position: u64, asked: u64, scoped_time: Option<Option<i64>>, requested_time: Option<i64>,
) {
    let agrees = match scoped_time {
        Some(recorded) => restore_plan::cut_time_agrees(requested_time, recorded),
        None => false,
    };
    let answers = evidence::answers_cut(position, asked, agrees);
    assert(answers <==> position == asked && scoped_time is Some
        && (requested_time is None || scoped_time == Some(requested_time)));
}

/// Recording the source prefix alone never records its following marker.
fn a_standing_must_reach_the_marker(frame: u64, marker: u64) {
    let recorded = evidence::already_recorded(Some(frame), marker);
    let source = evidence::source_end(marker);
    let prefix_only = evidence::already_recorded(source, marker);
    let absent = evidence::already_recorded(None, marker);
    assert((recorded <==> frame >= marker) && !prefix_only && !absent);
}

/// The public path excludes every maintenance class, even in a mixed submission.
/// On the permit path neither substitution nor an epoch change is admissible.
fn maintenance_requires_the_original_target_and_epoch(
    sweep: bool, expiry: bool, reclaim: bool, seed: bool,
    home: bool, original: bool, current: u64, issued: u64,
) {
    let public = writer_plan::public_submit_allowed(sweep, expiry, reclaim, seed);
    let target = writer_plan::permit_target_matches(home, original);
    let epoch = writer_plan::epoch_matches(current, issued);
    assert((sweep || expiry || reclaim || seed) ==> !public);
    assert((target && epoch) ==> (home && original && current == issued));
}

} // verus!
