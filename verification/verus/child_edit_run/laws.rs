//! Orders of events in which a child is linked or unlinked while others work on the same edit.

use crate::{child_edit_run::*, contract::Next, membership::Finish};
use vstd::prelude::*;

verus! {

/// **A child that ended while its entry was written is not linked.** Another helper finished the link and the disposal of the
/// child went through in between, so the entry that this helper wrote has to go again.
fn a_child_that_ended_meanwhile_is_withdrawn<H, F>(read: H) -> (out: Turn<H, F>)
    ensures out == asked::<H, F>(Act::Unlist, true, Stage::Unlisting(read, Finish::Withdraw)),
{
    let run = ChildEditRun { link: true, stage: Stage::Entering(read) };
    let entered: Turn<H, F> = run.on(Told::Entered);
    match entered {
        Next::Ask(_, run) => run.on(Told::Joins(false)),
        other => other,
    }
}

/// **A child that something is linked to keeps its entry.** An unlink that was refused asks for no removal at all.
fn a_refused_unlink_removes_nothing<H, F>(read: H, listed: bool) -> (out: Turn<H, F>)
    ensures out == storing::<H, F>(read, false, if listed { Finish::Keep } else { Finish::Uncount }),
{
    let run = ChildEditRun { link: false, stage: Stage::Spending(read) };
    let refused: Turn<H, F> = run.on(Told::Spent(false));
    match refused {
        Next::Ask(_, run) => run.on(Told::Listed(listed)),
        other => other,
    }
}

/// **A swap without an answer tells nobody how the edit ended.** The caller gets the failure, and its repeat reads the manifest.
fn a_swap_without_an_answer_is_no_end<H, F>(link: bool, how: Finish, why: F) -> (out: Turn<H, F>)
    ensures out == Next::<Act<H>, ChildEditRun<H>, End<F>>::Done(Err(Unfinished::Failed(why))),
{
    let run = ChildEditRun { link, stage: Stage::Storing(how) };
    run.on(Told::Failed(why))
}

/// **A child is told to be off its parent only once it is spent and no index names it.**
proof fn an_applied_unlink_left_no_entry<H>(read: H, how: Finish, link: bool)
    requires
        (ChildEditRun::<H> { link, stage: Stage::Storing(how) }).asks(Act::Store(read, how)),
        !link,
        applies(how),
    ensures gone() && unlisted(),
{
}

}
