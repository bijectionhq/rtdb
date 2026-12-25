// What the judgements of a tenure give together. Each law calls the shipped functions.
use crate::occupancy::move_keeps_writer;
use crate::recovery_cause::RecoveryCause;
use crate::tenure_step::{EndHeard, ReadGoal, fence_sent, next_cause, read_stands, read_through, reads_on};
use vstd::prelude::*;

verus! {

/// No writer stays on a segment that a fence of its own move may close.
fn a_marked_fence_leaves_no_writer(confirmed: bool, held: bool) {
    let kept = move_keeps_writer(fence_sent(confirmed, true), held);
    assert(!kept);
}

/// A move that sent no fence costs the writer nothing.
fn a_move_without_a_fence_keeps_its_writer() {
    let kept = move_keeps_writer(fence_sent(false, false), true);
    assert(kept);
}

/// However many failures follow, a reservation that the head is owed stays the cause.
fn a_reservation_outlasts_later_failures(second: RecoveryCause, third: RecoveryCause) {
    let held = next_cause(None, RecoveryCause::Reservation);
    let held = next_cause(Some(held), second);
    let held = next_cause(Some(held), third);
    assert(held is Reservation);
}

/// A reader at a recorded cut that has passed it is refused: it reads no further and does not answer.
fn a_reader_past_its_cut_is_refused(goal: ReadGoal, head: u64)
    requires goal.at_recorded(), head > goal.end(),
{
    let on = reads_on(goal, head);
    let stands = read_stands(goal, head);
    assert(!on && !stands);
}

/// A reader of the latest head that answers holds every commit that was acknowledged before the round. On the segment of an awake
/// database the premise is the log's: the end that a round names on a segment that still stands holds them all (areas `head_round`
/// and `fresh_observation`). A parked database acknowledges nothing past the cut that its head records.
fn an_opened_reader_misses_no_acknowledged_commit(seated: bool, cut: u64, heard: Option<EndHeard>, head: u64, acknowledged: u64)
    requires
        heard matches Some(EndHeard::At(end)) ==> acknowledged <= end,
        !seated ==> acknowledged <= cut,
{
    if let Some(goal) = read_through(false, seated, cut, heard) {
        if read_stands(goal, head) {
            assert(acknowledged <= head);
        }
    }
}

/// A reader that stopped at its root, or where its segment began, does not answer while the log goes on. It reads on.
fn a_reader_does_not_stop_at_its_root(cut: u64, root: u64, end: u64)
    requires root < end,
{
    if let Some(goal) = read_through(false, true, cut, Some(EndHeard::At(end))) {
        let on = reads_on(goal, root);
        let stands = read_stands(goal, root);
        assert(on && !stands);
    }
}

}
