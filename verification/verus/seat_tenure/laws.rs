// What the judgements of a tenure give together. Each law calls the shipped functions.
use crate::occupancy::move_keeps_writer;
use crate::recovery_cause::RecoveryCause;
use crate::tenure_step::{fence_sent, next_cause, read_stands, reads_on};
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
fn a_reader_past_its_cut_is_refused(seated: bool, head: u64, through: u64)
    requires head > through,
{
    let on = reads_on(true, seated, head, through);
    let stands = read_stands(true, head, through);
    assert(!on && !stands);
}

}
