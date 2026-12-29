//! What a caller hears of a child that ended, of one that lives, and of one whose birth could not be read.

use crate::{contract::Next, replay_run::*};
use vstd::prelude::*;

verus! {

/// **A child that ended is told as ended, whatever was read of its birth before.** No spent id is told in its place.
fn an_ended_child_is_never_told_as_spent<B, D, F>(seen: Seen<B, F>, end: D) -> (out: Turn<B, D, F>)
    ensures out matches Next::Done(told) ==> told is Ok && told->Ok_0 is Ended,
{
    let run = ReplayRun { stage: Stage::End(seen) };
    run.on(Told::End(Some(end)))
}

/// **A child whose birth was read and that has not ended is told by that birth.** Nobody asks then whether the id is spent.
fn a_living_child_is_never_told_as_spent<B, D, F>(birth: B) -> (out: Turn<B, D, F>)
    ensures out == ends::<B, D, F>(Ok(Heard::Born(birth))),
{
    let first: Turn<B, D, F> = begin();
    let second = match first {
        Next::Ask(_, run) => run.on(Told::Birth(Some(birth))),
        other => other,
    };
    match second {
        Next::Ask(_, run) => run.on(Told::End(None)),
        other => other,
    }
}

/// **A birth that could not be read is never told as no birth.** The caller hears why it could not be read.
fn an_unread_birth_is_not_told_as_none<B, D, F>(why: F) -> (out: Turn<B, D, F>)
    ensures out == ends::<B, D, F>(Err(Unheard::Failed(why))),
{
    let run = ReplayRun { stage: Stage::Spent(Seen::Unread(why)) };
    run.on(Told::Spent(false))
}

}
