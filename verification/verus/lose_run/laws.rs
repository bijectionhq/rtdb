//! The End of a lost database, the legal holds that it leaves, and what a call may do with an answer that it did not get.

use crate::{contract::Next, drain_step::{Gates, HoldRecord, gates, leaves_slot}, lose_run::*};
use vstd::prelude::*;

verus! {

/// One legal hold of a lost database, from the End of the log to the slot that the hold has left.
ghost struct Left {
    /// The head ended lost.
    ended: bool,
    /// The collection pass is due.
    due: bool,
    /// The record of lost holds exists. Until then the hold counts as told.
    opened: bool,
    /// The masking mark of the lost database is closed.
    closed: bool,
    /// The hold is in the fence slot of its family.
    in_slot: bool,
    /// What the record says of the hold.
    record: HoldRecord,
}

/// One stored step after the End was sent. Any run can take it: the passes, a gate that meets the hold, and the custodian.
ghost enum Step {
    End,
    Arm,
    /// The record is written, create-only.
    Open { told: bool },
    /// The mark closes, which needs the record.
    Close,
    /// The hold is put on the record.
    HandOver,
    /// The hold leaves the slot, where the shipped rule lets it.
    Free,
    /// A delayed writer of the lost database puts the hold into the slot again.
    Late,
    Decide,
}

/// The step on the stored state. A stopped run leaves the state as it is, and the next one goes on from there.
spec fn moved(left: Left, step: Step) -> Left {
    match step {
        Step::End => Left { ended: true, ..left },
        Step::Arm => if left.ended { Left { due: true, ..left } } else { left },
        Step::Open { told } => if left.due && !left.opened {
            Left { opened: true, record: HoldRecord { told, ..left.record }, ..left }
        } else {
            left
        },
        Step::Close => if left.opened { Left { closed: true, ..left } } else { left },
        Step::HandOver => if left.closed && left.in_slot {
            Left { record: HoldRecord { handed: true, ..left.record }, ..left }
        } else {
            left
        },
        Step::Free => if call_ensures(leaves_slot, (left.closed, left.record), true) { Left { in_slot: false, ..left } } else { left },
        Step::Late => Left { in_slot: true, ..left },
        Step::Decide => Left { record: HoldRecord { decided: true, ..left.record }, ..left },
    }
}

spec fn history(left: Left, steps: Seq<Step>) -> Left
    decreases steps.len(),
{
    if steps.len() == 0 { left } else { moved(history(left, steps.drop_last()), steps.last()) }
}

/// The hold gates its units. Under an open mark its place in the slot does that. Under a closed one the shipped rule judges it
/// by the record, and none of its answers lets a write pass.
spec fn gated(left: Left) -> bool {
    &&& !left.closed ==> left.in_slot
    &&& left.closed ==> forall|drained: bool, named: bool, out: Gates|
        #[trigger] call_ensures(gates, (drained, Some(left.record), named), out) ==> !(out is Nothing)
}

/// **An undecided hold is never in neither place.** At every point from the End to the slot that is freed, whichever run took the
/// steps and wherever one stopped, the hold is in the slot or on the record. While nobody decided, and somebody may have been
/// told of it, it gates in both.
proof fn an_undecided_hold_is_in_the_slot_or_on_the_record(left: Left, steps: Seq<Step>)
    requires left.in_slot && !left.closed,
    ensures ({
        let after = history(left, steps);
        &&& after.in_slot || after.record.handed
        &&& after.record.told && !after.record.decided ==> gated(after)
    }),
    decreases steps.len(),
{
    if steps.len() > 0 {
        an_undecided_hold_is_in_the_slot_or_on_the_record(left, steps.drop_last());
        only_a_closed_mark_frees(left, steps.drop_last());
    }
    only_a_closed_mark_frees(left, steps);
}

/// While the mark is open the hold stays in the slot.
proof fn only_a_closed_mark_frees(left: Left, steps: Seq<Step>)
    requires left.in_slot,
    ensures !history(left, steps).closed ==> history(left, steps).in_slot,
    decreases steps.len(),
{
    if steps.len() > 0 {
        only_a_closed_mark_frees(left, steps.drop_last());
    }
}

/// **A call that is lost before it arms leaves nothing freed.** Until the pass is due the hold stands in the slot, so the next
/// caller finds it there and arms the pass.
proof fn nothing_is_freed_before_the_pass_is_due(left: Left, steps: Seq<Step>)
    requires left.in_slot && !left.due && !left.opened && !left.closed,
    ensures ({
        let after = history(left, steps);
        !after.due ==> after.in_slot && !after.opened && !after.closed
    }),
    decreases steps.len(),
{
    if steps.len() > 0 {
        nothing_is_freed_before_the_pass_is_due(left, steps.drop_last());
    }
}

/// **An unknown answer is never taken as "done" or "not done".** The seal got none. The caller hears that, and no act follows.
fn a_seal_without_an_answer_ends_the_run<C, L, O, F>(over: u64, why: F) -> (out: Turn<C, L, O, F>)
    ensures out == fails::<C, L, O, F>(Unfinished::Failed(why)),
{
    let run: LoseRun<C, L, O, F> = LoseRun { over, stage: Stage::Sealing };
    run.on(Told::Failed(why))
}

/// **A refused End gives the seat back and is told as it came.** Nothing is certified and nothing is armed.
fn a_refused_end_arms_nothing<C, L, O, F>(over: u64, why: F) -> (out: Turn<C, L, O, F>)
    ensures out == fails::<C, L, O, F>(Unfinished::Failed(why)),
{
    let run: LoseRun<C, L, O, F> = LoseRun { over, stage: Stage::Sealing };
    let released: Turn<C, L, O, F> = run.on(Told::Refused(why));
    match released {
        Next::Ask(Act::Release, run) => run.on(Told::Released),
        other => other,
    }
}

/// **Nothing older is given up without asking for it last.** The point that survives ends below the segment before the lost
/// one, so its members are asked right before the seal, and the seal carries what they answered.
fn the_members_are_asked_right_before_the_seal<C, L, O, F>(over: u64, case: C, proved: C) -> (out: Turn<C, L, O, F>)
    ensures out == next::<C, L, O, F>(Act::Seal { over, case: proved }, over, Stage::Sealing),
{
    let run: LoseRun<C, L, O, F> = LoseRun { over, stage: Stage::Holding { case, gives_up: true } };
    let asked: Turn<C, L, O, F> = run.on(Told::Held);
    match asked {
        Next::Ask(Act::Account { .. }, run) => run.on(Told::Accounted(proved)),
        other => other,
    }
}

}
