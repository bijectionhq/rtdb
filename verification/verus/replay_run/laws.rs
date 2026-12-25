//! What a caller hears of a child that ended, of a spent id, and of a fork that nothing tells of.

use crate::{contract::Next, replay_run::*};
use vstd::prelude::*;

verus! {

/// **A child that ended is told as ended, whatever was read of its birth before.** No spent id is told in its place.
fn an_ended_child_is_never_told_as_spent<B, D, F>(names_parent: bool, seen: Seen<B, F>, end: D) -> (out: Turn<B, D, F>)
    ensures out matches Next::Done(told) ==> told is Ok && told->Ok_0 is Ended,
{
    let run = ReplayRun { names_parent, stage: Stage::End(seen) };
    run.on(Told::End(Some(end)))
}

/// **Who names a parent hears of a spent id only after the child's origin was judged.**
fn a_spent_id_is_judged_by_its_origin<B, D, F>(seen: Seen<B, F>) -> (out: Turn<B, D, F>)
    ensures out == ask::<B, D, F>(Act::JudgeOrigin, true, Stage::OriginOfSpent),
{
    let run = ReplayRun { names_parent: true, stage: Stage::Spent(seen) };
    run.on(Told::Spent(true))
}

/// **A birth that could not be read is never told as no birth.** The caller hears why it could not be read.
fn an_unread_birth_is_not_told_as_none<B, D, F>(names_parent: bool, why: F) -> (out: Turn<B, D, F>)
    ensures out == ends::<B, D, F>(Err(Unheard::Failed(why))),
{
    let run = ReplayRun { names_parent, stage: Stage::Spent(Seen::Unread(why)) };
    run.on(Told::Spent(false))
}

/// **A fork that something tells of is not told as unborn.** The caller asks again and forks nothing else under the id.
fn a_traced_fork_is_unsettled<B, D, F>() -> (out: Turn<B, D, F>)
    ensures out == ends::<B, D, F>(Ok(Heard::Unsettled)),
{
    let run = ReplayRun { names_parent: true, stage: Stage::Traces };
    run.on(Told::Traces(true))
}

}
