//! Every declaration of one loss, whoever sends its seals and however late they arrive.

use crate::{contract::Next, lifecycle::succession::*, loss_run::*};
use vstd::prelude::*;

verus! {

/// The head of the lost database.
ghost struct Head {
    version: int,
    lost_to: Option<u128>,
}

/// One write that reaches the head. A lost write is not in the history, and a late or doubled one stands where it arrives.
ghost enum Reaches {
    /// The seal of a call under some retry key.
    Seal { over: u64, named: u128 },
    /// A write of the database itself, such as a takeover by another node. An ended head takes none.
    Another,
}

spec fn taken(head: Head, write: Reaches) -> Head {
    if head.lost_to is Some {
        head
    } else {
        match write {
            Reaches::Seal { over, named } =>
                if head.version == over { Head { version: head.version + 1, lost_to: Some(named) } } else { head },
            Reaches::Another => Head { version: head.version + 1, ..head },
        }
    }
}

spec fn history(head: Head, writes: Seq<Reaches>) -> Head
    decreases writes.len(),
{
    if writes.len() == 0 { head } else { taken(history(head, writes.drop_last()), writes.last()) }
}

/// Versions only grow, and an End stays.
proof fn a_head_never_goes_back(head: Head, writes: Seq<Reaches>)
    ensures
        history(head, writes).version >= head.version,
        head.lost_to is Some ==> history(head, writes) == head,
    decreases writes.len(),
{
    if writes.len() > 0 {
        a_head_never_goes_back(head, writes.drop_last());
    }
}

/// **One loss of a version, and one successor.** Two seals over the same version never both land, whatever reaches the head
/// before, between and after them. Once the first one landed, the second changes nothing.
proof fn a_second_seal_changes_nothing(before: Head, over: u64, first: u128, second: u128, between: Seq<Reaches>)
    requires before.lost_to is None && before.version == over,
    ensures ({
        let sealed = taken(before, Reaches::Seal { over, named: first });
        let later = history(sealed, between);
        &&& later.lost_to == Some(first)
        &&& taken(later, Reaches::Seal { over, named: second }) == later
    }),
{
    a_head_never_goes_back(taken(before, Reaches::Seal { over, named: first }), between);
}

/// **A late seal ends no head that went on.** The database was not lost and left the version that the key records. No seal of
/// that key lands on it any more, so its successor can end.
proof fn a_late_seal_ends_no_head_that_went_on(went_on: Head, writes: Seq<Reaches>, over: u64, named: u128)
    requires went_on.version > over,
    ensures ({
        let later = history(went_on, writes);
        taken(later, Reaches::Seal { over, named }) == later
    }),
{
    a_head_never_goes_back(went_on, writes);
}

/// **A repeat after a crash gives the same end.** The caller before was lost after its seal landed. The next one completes
/// that loss and is told it: it waits for nothing, and it bears and seals nothing.
fn a_repeat_is_told_the_loss<C, S, O, F>(planned: u64, successor: u128, version: u64, end: u64, outcome: O) -> (out: Turn<C, S, O, F>)
    ensures out == Next::<Act<C, S>, LossRun<C, F>, Result<O, Unfinished<F>>>::Done(Ok(outcome)),
{
    let first: Turn<C, S, O, F> = begin(planned, successor, Found::Lost { version, end, named: successor });
    match first {
        Next::Ask(_, run) => run.on(Told::Finished { same_order: true, outcome }),
        other => other,
    }
}

/// **A repeat that finds the head open waits again.** Nothing says how long the call before it waited, so the birth is asked
/// for only after this call's own wait.
fn a_repeat_waits_the_whole_window<C, S, O, F>(planned: u64, successor: u128, checked: C) -> (out: Turn<C, S, O, F>)
    ensures out == next::<C, S, O, F>(Act::Wait, planned, successor, crate::loss_run::Stage::Waiting { checked }),
{
    let first: Turn<C, S, O, F> = begin(planned, successor, Found::Open { version: planned });
    match first {
        Next::Ask(_, run) => run.on(Told::Checked(checked)),
        other => other,
    }
}

/// The completed wait carries the original check into birth and that birth into the seal of the same version.
fn the_wait_preserves_the_order_through_sealing<C, S, O, F>(
    planned: u64, successor: u128, checked: C, born: S,
) -> (out: Turn<C, S, O, F>)
    ensures out == next::<C, S, O, F>(
        Act::Seal { over: planned, named: successor, born }, planned, successor, crate::loss_run::Stage::Sealing),
{
    let wait: Turn<C, S, O, F> = a_repeat_waits_the_whole_window(planned, successor, checked);
    let birth: Turn<C, S, O, F> = match wait {
        Next::Ask(_, run) => run.on(Told::Waited),
        other => return other,
    };
    assert(birth == next::<C, S, O, F>(
        Act::Birth { over: planned, named: successor, checked }, planned, successor, crate::loss_run::Stage::Birthing));
    match birth {
        Next::Ask(_, run) => run.on(Told::Born(born)),
        other => other,
    }
}

/// **An unknown answer is never taken as "not done".** The seal got no answer. If the head shows this very loss, the caller is
/// told it. If it is still at the recorded version, the seal can land later: the caller hears the failure as it came, and the
/// successor is left to its timer.
fn a_seal_without_an_answer_is_read_for<C, S, O, F>(planned: u64, successor: u128, why: F, landed: Option<(u64, u64, O)>) -> (out: Turn<C, S, O, F>)
    ensures
        landed matches Some((_, _, outcome)) ==> out == Next::<Act<C, S>, LossRun<C, F>, Result<O, Unfinished<F>>>::Done(Ok(outcome)),
        landed is None ==> out == Next::<Act<C, S>, LossRun<C, F>, Result<O, Unfinished<F>>>::Done(Err(Unfinished::Failed(why))),
{
    let run: LossRun<C, F> = LossRun { planned, successor, stage: crate::loss_run::Stage::Sealing };
    let asked: Turn<C, S, O, F> = run.on(Told::Failed { why, unsealed: false });
    let run = match asked {
        Next::Ask(_, run) => run,
        other => return other,
    };
    match landed {
        None => run.on(Told::Stands(Found::Open { version: planned })),
        Some((version, end, outcome)) => {
            let read: Turn<C, S, O, F> = run.on(Told::Stands(Found::Lost { version, end, named: successor }));
            match read {
                Next::Ask(_, run) => run.on(Told::Finished { same_order: true, outcome }),
                other => other,
            }
        }
    }
}

/// **No successor is given up on silence.** The head doesn't answer after a refusal, so nobody knows whether another call under
/// the key sealed the loss to this successor. The run ends without touching it.
fn a_silent_head_gives_up_no_successor<C, S, O, F>(planned: u64, successor: u128, why: F, silence: F, unsealed: bool) -> (out: Turn<C, S, O, F>)
    ensures out == Next::<Act<C, S>, LossRun<C, F>, Result<O, Unfinished<F>>>::Done(Err(Unfinished::Failed(why))),
{
    let run: LossRun<C, F> = LossRun { planned, successor, stage: crate::loss_run::Stage::Reading { why, unsealed } };
    run.on(Told::Failed { why: silence, unsealed: true })
}

}
