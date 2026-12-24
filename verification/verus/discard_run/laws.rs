//! What a discard does for certain, step by step.

use crate::{contract::Next, discard_run::*};
use vstd::prelude::*;

verus! {

/// **A discard ends nothing that an attach has.** The attach keeps its fork, and the discard hears of it.
fn an_attached_fork_is_refused<P, H, F, E>(names: DiscardRun<P, F>) -> (out: Turn<P, H, F, E>)
    requires names.stage == Stage::<P, F>::Naming(Found::Attached),
    ensures out == Next::<Act<P, H, F>, DiscardRun<P, F>, Result<F, Undone<E>>>::Done(Err(Undone::Attached)),
{
    names.on(Told::Named)
}

/// **A fork that expired gets no birth record from a discard.** Nothing would end that record.
fn a_fork_that_ends_itself_gets_no_birth_record<P, H, F, E>(spent: bool) -> (out: Turn<P, H, F, E>)
    ensures out is Done,
{
    let run: DiscardRun<P, F> = DiscardRun { stage: Stage::Asking { ends_itself: true } };
    run.on(Told::Spent(spent))
}

/// **A fence or a drop is recorded before the caller hears of it.** From the end of the fork one way leads to the answer.
fn an_end_is_recorded_before_it_is_told<P, H, F, E>(claim: P, end: F) -> (out: Turn<P, H, F, E>)
    ensures out matches Next::Ask(act, _) && act == Act::<P, H, F>::Record(claim, end),
{
    let run: DiscardRun<P, F> = DiscardRun { stage: Stage::Ending };
    run.on(Told::Ended(claim, end))
}

/// **A failure in the middle ends nothing else.** The retry finds the claim and goes on from it.
fn a_failure_stops_the_discard<P, H, F, E>(run: DiscardRun<P, F>, why: E) -> (out: Turn<P, H, F, E>)
    ensures out == Next::<Act<P, H, F>, DiscardRun<P, F>, Result<F, Undone<E>>>::Done(Err(Undone::Failed(why))),
{
    run.on(Told::Failed(why))
}

}
