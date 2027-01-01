//! The order in which one record goes to the log, without the calls.
//!
//! A process can stop right behind an append, and then nobody may ever ask for its database again. So the record of an erase is
//! appended only once the due stands that has the database's writer finish the erase. [`super::super::erasure`] has the act of
//! that due in `finish_run`. `verification/verus/erase_due` mounts both files.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan, contract::Law};
#[cfg(verus_keep_ghost)]
use {rtdb_effects::plan::contract::leads, vstd::prelude::*};

/// What the run asks for. `W` is the record.
pub enum Ask<W> {
    /// Arm the due of an unfinished erase.
    Arm,
    /// Settle in the record the staging that its closed units reach.
    Stage(W),
    Append(W),
}

pub enum Told<W, P, E> {
    Armed,
    Staged(W),
    Appended(P),
    /// The step failed, or nothing says that it was done.
    Failed(E),
}

pub enum Refusal<E> {
    /// Nothing was sent.
    Unsent(E),
    /// The append failed, and says itself what the log may hold.
    Append(E),
    /// An answer belongs to another step.
    Stray,
}

enum Stage<W> {
    Arming(W),
    Staging,
    Appending,
}

/// The commit of one record, waiting for one answer.
pub struct CommitRun<W> {
    erases: bool,
    stage: Stage<W>,
}

type Step<W, P, E> = Next<Ask<W>, CommitRun<W>, Result<P, Refusal<E>>>;

#[cfg(verus_keep_ghost)]
verus! {

pub ghost struct Goal {
    /// The record can owe a ledger entry.
    pub erases: bool,
}

// The facts about the database at hand. They have no definition, so whatever is proved holds for every history.

/// The due of an unfinished erase was armed in this run. Its act answers done only as `finish_run` says.
pub uninterp spec fn due_stands() -> bool;
/// The record holds the settlement of the staging that its closed units reach.
pub uninterp spec fn staged<W>(record: W) -> bool;
pub uninterp spec fn landed<P>(place: P) -> bool;

pub open spec fn answered<W, P, E>(ask: Ask<W>, told: Told<W, P, E>) -> bool {
    match (ask, told) {
        (_, Told::Failed(_)) => true,
        (Ask::Arm, Told::Armed) => due_stands(),
        (Ask::Stage(_), Told::Staged(record)) => staged(record),
        (Ask::Append(_), Told::Appended(place)) => landed(place),
        _ => false,
    }
}

impl<W> CommitRun<W> {
    pub closed spec fn aim(self) -> Goal { Goal { erases: self.erases } }

    /// The run waits for the answer to `ask`, and what `ask` stands on is known.
    pub closed spec fn asks(self, ask: Ask<W>) -> bool {
        match (self.stage, ask) {
            (Stage::Arming(_), Ask::Arm) => true,
            (Stage::Staging, Ask::Stage(_)) => self.erases ==> due_stands(),
            (Stage::Appending, Ask::Append(record)) => (self.erases ==> due_stands()) && staged(record),
            _ => false,
        }
    }

    pub closed spec fn rest(self) -> (nat, nat) {
        (0, match self.stage {
            Stage::Arming(_) => 2,
            Stage::Staging => 1,
            Stage::Appending => 0,
        })
    }

    pub closed spec fn failed_step<P, E>(self, answer: Told<W, P, E>, out: Step<W, P, E>) -> bool {
        &&& ((self.stage, answer) matches (Stage::Arming(_), Told::Failed(cause))
            ==> out == Next::<Ask<W>, CommitRun<W>, Result<P, Refusal<E>>>::Done(Err(Refusal::Unsent(cause))))
        &&& ((self.stage, answer) matches (Stage::Staging, Told::Failed(cause))
            ==> out == Next::<Ask<W>, CommitRun<W>, Result<P, Refusal<E>>>::Done(Err(Refusal::Unsent(cause))))
        &&& ((self.stage, answer) matches (Stage::Appending, Told::Failed(cause))
            ==> out == Next::<Ask<W>, CommitRun<W>, Result<P, Refusal<E>>>::Done(Err(Refusal::Append(cause))))
    }
}

impl<W, P, E> Law<Ask<W>, Told<W, P, E>, Result<P, Refusal<E>>> for CommitRun<W> {
    type Goal = Goal;

    open spec fn goal(&self) -> Goal { self.aim() }

    open spec fn awaits(&self, request: Ask<W>) -> bool { self.asks(request) }

    open spec fn answers(request: Ask<W>, answer: Told<W, P, E>) -> bool { answered(request, answer) }

    open spec fn meets(goal: Goal, end: Result<P, Refusal<E>>) -> bool {
        match end {
            Ok(place) => landed(place) && (goal.erases ==> due_stands()),
            Err(refusal) => !(refusal is Stray),
        }
    }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

/// Whatever becomes of the process from the append on, the due of the erase stands.
pub proof fn an_erase_is_appended_only_under_its_due<W>(run: CommitRun<W>, record: W)
    requires run.asks(Ask::Append(record)), run.aim().erases,
    ensures due_stands(),
{
}

}

/// Starts the commit of `record`. `erases` says whether it can owe a ledger entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures leads::<Ask<W>, Told<W, P, E>, Result<P, Refusal<E>>, CommitRun<W>>(out, Goal { erases }),
))]
pub fn begin<W, P, E>(record: W, erases: bool) -> Step<W, P, E> {
    if erases {
        Next::Ask(Ask::Arm, CommitRun { erases, stage: Stage::Arming(record) })
    } else {
        Next::Ask(Ask::Stage(record), CommitRun { erases, stage: Stage::Staging })
    }
}

#[cfg(not(verus_keep_ghost))]
impl<W, P, E> Law<Ask<W>, Told<W, P, E>, Result<P, Refusal<E>>> for CommitRun<W> {}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<W, P, E> Plan<Ask<W>, Told<W, P, E>, Result<P, Refusal<E>>> for CommitRun<W> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures self.failed_step(answer, out),
    ))]
    fn step(self, answer: Told<W, P, E>) -> Step<W, P, E> {
        let CommitRun { erases, stage } = self;
        match (stage, answer) {
            (Stage::Arming(record), Told::Armed) => Next::Ask(Ask::Stage(record), CommitRun { erases, stage: Stage::Staging }),
            (Stage::Staging, Told::Staged(record)) => Next::Ask(Ask::Append(record), CommitRun { erases, stage: Stage::Appending }),
            (Stage::Appending, Told::Appended(place)) => Next::Done(Ok(place)),
            (Stage::Appending, Told::Failed(why)) => Next::Done(Err(Refusal::Append(why))),
            (_, Told::Failed(why)) => Next::Done(Err(Refusal::Unsent(why))),
            _ => Next::Done(Err(Refusal::Stray)),
        }
    }
}
