// What a raise of the history floor keeps (`spec/history.allium` `RaiseFloor`, `rtdb_writer` `raise_floor`).
use crate::raise_step::{clamps_further, collection_owed, limits_raise, lowest, needs_record, raise_end, unfinished, within_head};
use crate::raise_step::{PinReport, ReactionWindow, pin_report, reaction_log, reaction_window, roll_past_cut};
use vstd::prelude::*;

verus! {

fn a_pin_only_witnesses_its_own_strict_clamp(held: u64, requested: u64, clamp: u64) {
    let report = pin_report(held, requested, clamp);
    let target = raise_end(requested, Some(held));
    assert(report is Outside <==> target == requested);
    assert(report is Witness <==> target < requested && target == clamp);
}

fn a_retry_requires_a_distinct_present_cut(raised: Option<u64>) {
    let missing = roll_past_cut(None, raised);
    let same = roll_past_cut(Some(raised), raised);
    let empty = roll_past_cut(Some(None), raised);
    assert(!missing && !same);
    assert(empty <==> raised is Some);
}

fn restore_uses_the_seated_log_and_requested_cap(head: u64, floor: u64, cap: u64, seated: u64, fresh: u64) {
    let placed = reaction_log(true, Some(seated), Some(fresh));
    let local = reaction_log(false, Some(seated), Some(fresh));
    let current = reaction_window(head, floor, None);
    let restore = reaction_window(head, floor, Some(cap));
    assert(placed is None && local == Some(seated));
    assert(current == ReactionWindow::Live(head, floor));
    assert(restore == ReactionWindow::Checkpoint(cap));
}

proof fn the_lowest_is_below_each(holds: Seq<u64>, n: int, j: int)
    requires 0 <= j < n <= holds.len(),
    ensures lowest(holds, n) is Some, lowest(holds, n)->0 <= holds[j],
    decreases n,
{
    if j < n - 1 {
        the_lowest_is_below_each(holds, n - 1, j);
    }
}

/// A raise that weighs every hold ends at or below each of them, and never past what was asked.
pub fn a_raise_never_passes_a_hold(requested: u64, holds: &[u64]) {
    let mut clamp: Option<u64> = None;
    let mut i = 0;
    while i < holds.len()
        invariant i <= holds.len(), clamp == lowest(holds@, i as int),
        decreases holds.len() - i,
    {
        if clamps_further(clamp, holds[i]) { clamp = Some(holds[i]); }
        i += 1;
    }
    let end = raise_end(requested, clamp);
    assert(end <= requested);
    assert forall|j: int| 0 <= j < holds.len() implies end <= holds[j] by {
        the_lowest_is_below_each(holds@, holds.len() as int, j);
    }
}

/// Filtering out a nonbinding hold preserves the end, and no collection is owed
/// once the collected prefix reaches the hold, the head, or the effective floor.
pub fn collection_respects_the_reported_clamp(
    requested: u64, head: u64, held: u64, collected: u64, in_force: u64,
) {
    if within_head(requested, head) {
        let limits = limits_raise(held, requested);
        let end = raise_end(requested, if limits { Some(held) } else { None });
        let unfiltered = raise_end(requested, Some(held));
        assert(end == unfiltered);
        if collection_owed(collected, end, in_force) {
            assert(collected < held && collected < head && collected < in_force);
        }
    }
}

/// A retry after the fold must finish the annex and publish the root without appending a second record.
pub fn retry_finishes_without_appending(goal: u64, effective: u64, published: Option<u64>) {
    let append = needs_record(goal, effective, Some(goal));
    let pending = unfinished(goal, effective, published);
    assert(!append);
    assert(effective < goal || published is None ==> pending);
}

/// A finished raise is in force at the head and in the newest root.
pub fn a_finished_raise_is_in_both_places(end: u64, in_force: u64, root: Option<u64>) {
    if !unfinished(end, in_force, root) {
        assert(end <= in_force && root is Some && end <= root->0);
    }
}

}
