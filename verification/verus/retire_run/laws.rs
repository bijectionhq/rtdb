//! The last step of a Move after a crash, a lost answer or another finisher.

use crate::{contract::Next, lifecycle::succession::MoveStep, retire_run::*};
use vstd::prelude::*;

verus! {

/// **A repeat after a crash gives the same end.** The caller before was lost after its release landed. The next one finds no
/// Move on the head, removes nothing and marks the source.
fn a_repeat_after_the_release_removes_nothing<H, N, F>() -> (out: Turn<H, N, F>)
    ensures out == done::<H, N, F>(),
{
    let first: Turn<H, N, F> = begin();
    match first {
        Next::Ask(_, run) => run.on(Told::Unselected),
        other => other,
    }
}

/// **An unknown answer is never taken as "not done", nor as done.** After a release that failed or was refused the head decides:
/// the source is marked if the Move is off it, and otherwise the caller is told which of the two it was.
fn a_release_without_an_answer_is_read_for<H, N, F>(why: F, refused: bool, gone: bool) -> (out: Turn<H, N, F>)
    ensures
        gone ==> out == done::<H, N, F>(),
        !gone ==> out == Next::<Act<H, N>, RetireRun<F>, Result<(), Unfinished<F>>>::Done(Err(
            if refused { Unfinished::NotDone(why) } else { Unfinished::Failed(why) })),
{
    let run = RetireRun { stage: Stage::Releasing };
    let asked: Turn<H, N, F> = run.on(if refused { Told::NotDone(why) } else { Told::Failed(why) });
    match asked {
        Next::Ask(_, run) => run.on(Told::Seen { gone }),
        other => other,
    }
}

/// **No act without its evidence.** While the destination has not adopted the head, the source keeps every due.
fn a_fenced_head_loses_no_due<H, N, F>(head: H) -> (out: Turn<H, N, F>)
    ensures stops(out),
{
    let run = RetireRun { stage: Stage::Reading };
    run.on(Told::Selected { step: MoveStep::Fenced, head })
}

}
