//! The act of the due that stands before every erase, without its reads and writes.
//!
//! The due is armed before the record of the erase is sent (`pipeline/writer/commit_run.rs`), so it can fire while that record
//! may still land. An answer of done would then leave the erase to nobody. So the act first makes sure that the writer has no
//! undecided append. A new writer has none, because its opening shut out the one before it. Then the act finishes what the log
//! owes, and reports the dues that follow. Any other order could overlook the record. `verification/verus/erase_due` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan, contract::Law};
#[cfg(verus_keep_ghost)]
use {rtdb_effects::plan::contract::leads, vstd::prelude::*};

pub enum Ask {
    /// Is every record that this writer sent decided, and the seat still its own?
    Settle,
    /// Tell the descendants of the erase that is owed, remove copies without an erase, and name the rows that an erase owes here.
    Finish,
    /// Arm every due that the database owes now, with the job that destroys the keys.
    Report,
}

pub enum Told<E> {
    Settled(bool),
    /// Whether nothing is left to finish.
    Finished(bool),
    Reported,
    /// The step failed, or nothing says that it was done.
    Failed(E),
}

pub enum Refusal<E> {
    Failed(E),
    /// An answer belongs to another step.
    Stray,
}

enum Stage {
    Settling,
    Finishing,
    Reporting,
}

/// One act of the due, waiting for one answer. It ends with whether the due may go.
pub struct FinishRun {
    stage: Stage,
}

type Step<E> = Next<Ask, FinishRun, Result<bool, Refusal<E>>>;

#[cfg(verus_keep_ghost)]
verus! {

// The facts about the database at hand. They have no definition, so whatever is proved holds for every history.

/// Every record that a writer of the database sent before this act is in the log that the act reads, or can never land.
pub uninterp spec fn decided() -> bool;
/// No erase in that log owes its entry, its mark or the names of its rows.
pub uninterp spec fn finished() -> bool;
/// The dues that the finished erases owe are armed.
pub uninterp spec fn reported() -> bool;

pub open spec fn answered<E>(ask: Ask, told: Told<E>) -> bool {
    match (ask, told) {
        (_, Told::Failed(_)) => true,
        (Ask::Settle, Told::Settled(all)) => all ==> decided(),
        (Ask::Finish, Told::Finished(all)) => all ==> finished(),
        (Ask::Report, Told::Reported) => reported(),
        _ => false,
    }
}

impl FinishRun {
    /// The run waits for the answer to `ask`, and what `ask` stands on is known.
    pub closed spec fn asks(self, ask: Ask) -> bool {
        match (self.stage, ask) {
            (Stage::Settling, Ask::Settle) => true,
            (Stage::Finishing, Ask::Finish) => decided(),
            (Stage::Reporting, Ask::Report) => decided() && finished(),
            _ => false,
        }
    }

    pub closed spec fn rest(self) -> (nat, nat) {
        (0, match self.stage {
            Stage::Settling => 2,
            Stage::Finishing => 1,
            Stage::Reporting => 0,
        })
    }
}

impl<E> Law<Ask, Told<E>, Result<bool, Refusal<E>>> for FinishRun {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Ask) -> bool { self.asks(request) }

    open spec fn answers(request: Ask, answer: Told<E>) -> bool { answered(request, answer) }

    open spec fn meets(goal: (), end: Result<bool, Refusal<E>>) -> bool {
        match end {
            Ok(ends) => ends ==> decided() && finished() && reported(),
            Err(refusal) => !(refusal is Stray),
        }
    }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

/// The log is read for an owed erase only once no record can still join it.
pub proof fn the_log_is_judged_after_the_last_append(run: FinishRun)
    requires run.asks(Ask::Finish),
    ensures decided(),
{
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures leads::<Ask, Told<E>, Result<bool, Refusal<E>>, FinishRun>(out, ()),
))]
pub fn begin<E>() -> Step<E> {
    Next::Ask(Ask::Settle, FinishRun { stage: Stage::Settling })
}

#[cfg(not(verus_keep_ghost))]
impl<E> Law<Ask, Told<E>, Result<bool, Refusal<E>>> for FinishRun {}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<E> Plan<Ask, Told<E>, Result<bool, Refusal<E>>> for FinishRun {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures answer matches Told::Failed(cause)
            ==> out == Next::<Ask, FinishRun, Result<bool, Refusal<E>>>::Done(Err(Refusal::Failed(cause))),
    ))]
    fn step(self, answer: Told<E>) -> Step<E> {
        match (self.stage, answer) {
            (Stage::Settling, Told::Settled(true)) => Next::Ask(Ask::Finish, FinishRun { stage: Stage::Finishing }),
            (Stage::Settling, Told::Settled(false)) => Next::Done(Ok(false)),
            (Stage::Finishing, Told::Finished(true)) => Next::Ask(Ask::Report, FinishRun { stage: Stage::Reporting }),
            (Stage::Finishing, Told::Finished(false)) => Next::Done(Ok(false)),
            (Stage::Reporting, Told::Reported) => Next::Done(Ok(true)),
            (_, Told::Failed(why)) => Next::Done(Err(Refusal::Failed(why))),
            _ => Next::Done(Err(Refusal::Stray)),
        }
    }
}
