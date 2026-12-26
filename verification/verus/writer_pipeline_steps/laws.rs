//! Cross-step invariants over the writer, flush and restore pipeline step modules.

use crate::flush_plan;
use crate::restore_plan;
use crate::start_step::{Start, member_start, prior_progress, quiet_checkpoint};
use crate::writer_plan;
use vstd::prelude::*;

verus! {

/// A pending slot cannot prove quiet history, and a failure of either read remains a failure.
fn unread_history_never_justifies_a_jump(root: u64, reason: u64, initial: u64) {
    let pending = quiet_checkpoint::<u64, u64>(root, Ok(true));
    let unread = quiet_checkpoint(root, Err(reason));
    let progress = prior_progress(Err(reason), initial);
    assert(pending == Ok(None));
    assert(unread == Err(reason));
    assert(progress == Err(reason));
}

/// Checking the idle interval starts at the least position covering both enrollment and the host cursor.
/// A retired wake can never justify such a check, even if the host has caught up.
fn the_host_owes_nothing_before_a_continuity_check(
    retained: bool, consumed: u64, complete: u64, enrolled_at: u64, candidate: u64,
) {
    match member_start(retained, consumed, complete, enrolled_at) {
        Start::OwnCursor => assert(!retained),
        Start::OwesEarlier(through) => assert(retained && complete < through && through == consumed),
        Start::CheckAfter(after) => {
            assert(retained && consumed <= complete && complete <= after && enrolled_at <= after);
            assert(complete <= candidate && enrolled_at <= candidate ==> after <= candidate);
        }
    }
}

/// A waiting derived publication or an upcoming log roll forces a finishing cut to drain,
/// and a failed cut step never keeps a next task or skips failure recovery.
fn a_waiting_publication_forces_cut_drain(
    requested: writer_plan::CutSchedule, is_handoff: bool, is_advance: bool, has_next_task: bool,
) {
    let rolled = writer_plan::next_cut_schedule(true);
    assert(rolled is Drain);
    let queued = writer_plan::step_cut_schedule(false, requested);
    assert(queued is Drain);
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

/// A forced-stamped or round-needing write never uses an append witness, and skipping deadline
/// decode requires both a staged decision and no expiry, removal, edit, or retirement side effects.
fn a_forced_stamp_never_uses_append_witness(
    batchable: bool, open_time: bool, needs_round: bool, facts: writer_plan::PlainPutFacts,
) {
    let forced_w = writer_plan::allows_append_witness(true, batchable, open_time, needs_round);
    let round_w = writer_plan::allows_append_witness(false, batchable, open_time, true);
    assert(!forced_w);
    assert(!round_w);
    let skips = writer_plan::skips_deadline_decode(facts);
    assert(skips ==> (facts.has_decision && facts.no_expiries && facts.no_head_removals
        && facts.no_reaction_edits && facts.no_retirement_section));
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

/// An unsettled head projects version zero, a fenced writer stops collection reporting,
/// and a wrong epoch cannot advance a residual key sweep.
fn an_unsettled_head_projects_zero_and_fenced_collection_stops(
    head_version: u64, same_epoch: bool, head_matches: bool, same_segment: bool, matches_observed: bool,
) {
    let projected = flush_plan::projected_head_version(false, head_version);
    let current = flush_plan::collection_report_still_current(same_epoch, head_matches, true);
    let seat = flush_plan::sweep_seat_valid(false, same_segment, matches_observed);
    assert(projected == 0);
    assert(!current);
    assert(!seat);
}

/// A rewind record must be masked while a stamp record must be unmasked, a committed page
/// holds exactly one record, and the unreadable answer floor dominates both restore and floor raises.
fn a_restore_record_and_floor_keep_their_bounds(
    same_through: bool, same_root: bool, same_previous: bool,
    is_beacon: bool, marker_matches: bool,
    same_segment: bool, same_lsn: bool,
    restored: u64, raised: u64,
) {
    let rewind = restore_plan::rewind_record_valid(false, same_through, same_root, same_previous);
    let stamp = restore_plan::stamp_record_valid(true, is_beacon, marker_matches);
    let page = restore_plan::committed_page_valid(same_segment, same_lsn, 0);
    assert(!rewind);
    assert(!stamp);
    assert(!page);
    let floor = restore_plan::unreadable_answer_floor(restored, raised);
    assert(floor >= restored && floor >= raised);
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
