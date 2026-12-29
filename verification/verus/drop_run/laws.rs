//! A Drop that comes again, one whose head is hidden, and one that gets no answer.

use crate::{contract::Next, drop_run::*};
use vstd::prelude::*;

verus! {

/// **A repeat after a crash gives the same end.** The caller before was lost after its End landed. The next one completes that
/// Drop and is told it, and it sends no seal.
fn a_repeat_is_told_the_drop<B, D, C, O, F>(base: B, due: D, outcome: O) -> (out: Turn<B, D, C, O, F>)
    ensures out == Next::<Act<B, D, C>, DropRun, Result<O, Unfinished<F>>>::Done(Ok(outcome)),
{
    let mut turn: Turn<B, D, C, O, F> = begin();
    turn = match turn { Next::Ask(_, run) => run.on(Told::Settled), other => other };
    turn = match turn { Next::Ask(_, run) => run.on(Told::Read(base)), other => other };
    turn = match turn { Next::Ask(_, run) => run.on(Told::Derived { found: Found::Dropped, due }), other => other };
    match turn { Next::Ask(_, run) => run.on(Told::Finished(outcome)), other => other }
}

/// **A hidden head is not ended on a doubt.** What another caller left on the database could not be finished. The caller hears
/// that, and no head is read or ended.
fn a_doubt_about_what_was_left_stops_the_drop<B, D, C, O, F>(doubt: F) -> (out: Turn<B, D, C, O, F>)
    ensures out == fails::<B, D, C, O, F>(Unfinished::Failed(doubt)),
{
    let first: Turn<B, D, C, O, F> = begin();
    match first { Next::Ask(_, run) => run.on(Told::Failed(doubt)), other => other }
}

/// **An order for another standing ends nothing.** A suspension, a Resume or a quarantine came between the order and the read.
fn an_order_over_another_standing_ends_nothing<B, D, C, O, F>(due: D) -> (out: Turn<B, D, C, O, F>)
    ensures out == fails::<B, D, C, O, F>(Unfinished::Unobserved),
{
    let run = DropRun { stage: Stage::Deriving };
    run.on(Told::Derived { found: Found::Open { observed: false }, due })
}

/// **An unknown answer is never taken as "done".** The End got none. The caller hears that, and a repeat reads the head.
fn a_seal_without_an_answer_is_told_as_such<B, D, C, O, F>(why: F) -> (out: Turn<B, D, C, O, F>)
    ensures out == fails::<B, D, C, O, F>(Unfinished::Failed(why)),
{
    let run = DropRun { stage: Stage::Sealing };
    run.on(Told::Failed(why))
}

}
