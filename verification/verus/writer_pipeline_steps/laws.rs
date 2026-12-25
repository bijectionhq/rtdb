//! Cross-step invariants over the writer, flush and restore pipeline step modules.

use crate::flush_plan;
use crate::restore_plan;
use crate::writer_plan;
use vstd::prelude::*;

verus! {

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
    assert(!writer_plan::allows_idle_cut(cut_active, nonzero_max_age, false));
}

/// A forced-stamped or round-needing write never uses an append witness, and skipping deadline
/// decode requires both a staged decision and no expiry, removal, edit, or retirement side effects.
fn a_forced_stamp_never_uses_append_witness(
    batchable: bool, open_time: bool, needs_round: bool, facts: writer_plan::PlainPutFacts,
) {
    assert(!writer_plan::allows_append_witness(true, batchable, open_time, needs_round));
    assert(!writer_plan::allows_append_witness(false, batchable, open_time, true));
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
    assert(!flush_plan::flush_due_now(live, is_park, policy_due, bytes_due, forced));
    assert(!flush_plan::commit_cut_unmoved(false, basis_matches, erasure_current));
}

/// An unsettled head projects version zero, a fenced writer stops collection reporting,
/// and a wrong epoch cannot advance a residual key sweep.
fn an_unsettled_head_projects_zero_and_fenced_collection_stops(
    head_version: u64, same_epoch: bool, head_matches: bool, same_segment: bool, matches_observed: bool,
) {
    assert(flush_plan::projected_head_version(false, head_version) == 0);
    assert(!flush_plan::collection_report_still_current(same_epoch, head_matches, true));
    assert(!flush_plan::sweep_seat_valid(false, same_segment, matches_observed));
}

/// A rewind record must be masked while a stamp record must be unmasked, a committed page
/// holds exactly one record, and the unreadable answer floor dominates both restore and floor raises.
fn a_restore_record_and_floor_keep_their_bounds(
    same_through: bool, same_root: bool, same_previous: bool,
    is_beacon: bool, marker_matches: bool,
    same_segment: bool, same_lsn: bool,
    restored: u64, raised: u64,
) {
    assert(!restore_plan::rewind_record_valid(false, same_through, same_root, same_previous));
    assert(!restore_plan::stamp_record_valid(true, is_beacon, marker_matches));
    assert(!restore_plan::committed_page_valid(same_segment, same_lsn, 0));
    let floor = restore_plan::unreadable_answer_floor(restored, raised);
    assert(floor >= restored && floor >= raised);
}

} // verus!
