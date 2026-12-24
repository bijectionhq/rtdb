//! The End of a lost database, the legal holds that it leaves, and what a call may do with an answer that it did not get.

use crate::{contract::Next, lose_run::*};
use vstd::prelude::*;

verus! {

/// The legal holds that a lost database still had in the fence slot of its family.
ghost struct Left {
    /// The head ended lost.
    ended: bool,
    /// The collection pass is due.
    due: bool,
    /// The holds on the record of the lost database, which gates their units until the custodian decides.
    recorded: Set<int>,
    /// The holds in the slot, which gate their units too.
    slot: Set<int>,
}

/// What reaches the lost database after its End was sent.
ghost enum Step {
    End,
    Arm,
    /// The pass puts one hold on record.
    Record(int),
    /// The pass takes one hold out of the slot.
    Free(int),
}

/// The pass frees only a hold that is on record, and there is no pass before the End and its due.
spec fn moved(left: Left, step: Step) -> Left {
    match step {
        Step::End => Left { ended: true, ..left },
        Step::Arm => if left.ended { Left { due: true, ..left } } else { left },
        Step::Record(hold) => if left.due && left.slot.contains(hold) {
            Left { recorded: left.recorded.insert(hold), ..left }
        } else {
            left
        },
        Step::Free(hold) => if left.due && left.recorded.contains(hold) {
            Left { slot: left.slot.remove(hold), ..left }
        } else {
            left
        },
    }
}

spec fn history(left: Left, steps: Seq<Step>) -> Left
    decreases steps.len(),
{
    if steps.len() == 0 { left } else { moved(history(left, steps.drop_last()), steps.last()) }
}

/// **No undecided hold is dropped by a loss.** Whatever steps a crash leaves out or repeats, each hold that the lost database had
/// in the slot gates its units from there or from the record.
proof fn every_hold_gates_from_the_slot_or_the_record(left: Left, steps: Seq<Step>, hold: int)
    requires left.slot.contains(hold) || left.recorded.contains(hold),
    ensures ({
        let after = history(left, steps);
        after.slot.contains(hold) || after.recorded.contains(hold)
    }),
    decreases steps.len(),
{
    if steps.len() > 0 {
        every_hold_gates_from_the_slot_or_the_record(left, steps.drop_last(), hold);
    }
}

/// **A call that is lost before it arms leaves nothing freed.** Until the pass is due the slot stands as it was, so the next
/// caller finds each hold there and arms the pass.
proof fn nothing_is_freed_before_the_pass_is_due(left: Left, steps: Seq<Step>)
    requires
        !left.due,
        forall|at: int| 0 <= at < steps.len() ==> !((#[trigger] steps[at]) is Arm),
    ensures
        !history(left, steps).due,
        history(left, steps).slot == left.slot,
    decreases steps.len(),
{
    if steps.len() > 0 {
        let before = steps.drop_last();
        assert forall|at: int| 0 <= at < before.len() implies !((#[trigger] before[at]) is Arm) by {
            assert(before[at] == steps[at]);
        }
        nothing_is_freed_before_the_pass_is_due(left, before);
        assert(!(steps[steps.len() - 1] is Arm));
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
