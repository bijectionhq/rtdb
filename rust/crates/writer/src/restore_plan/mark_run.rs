//! How a restore hides the parked head behind its mark, without the calls.
//!
//! A due that finds no mark spends itself, so it is armed after the head was read and before the mark, and again after each
//! read. The mark lands only on the head that was read. Thus a mark that stands has a due that still finds it, and a restore
//! whose process stops is finished or taken back without anybody asking.
//! `verification/verus/mark_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_run_plan::{Next, Plan, contract::Law};
#[cfg(verus_keep_ghost)]
use {rtdb_run_plan::contract::leads, vstd::prelude::*};

/// Each act of the round `round`. The rounds count down.
pub enum Ask {
    /// Read the head and the mark over it.
    Read { round: u64 },
    /// Arm the due that looks after this restore.
    Arm { round: u64 },
    /// Set the mark over the head that this round read.
    Mark { round: u64 },
}

pub enum Told<E> {
    Done,
    /// The mark of this order stands.
    Stands,
    /// The answer to [`Ask::Read`]: the head has no mark.
    Bare,
    /// The answer to [`Ask::Mark`]: another write came first.
    Moved,
    /// The act failed, or nobody answered. The mark can stand.
    Failed(E),
}

pub enum Refusal<E> {
    Failed(E),
    /// Other writes came first in every round.
    Busy,
    /// An answer belongs to another step.
    Stray,
}

enum Stage {
    Read,
    Arm,
    Mark,
}

/// The way of one restore to its mark, waiting for one answer.
pub struct MarkRun {
    round: u64,
    stage: Stage,
}

type End<E> = Result<(), Refusal<E>>;
type Step<E> = Next<Ask, MarkRun, End<E>>;

#[cfg(verus_keep_ghost)]
verus! {

// The facts about the head. They have no definition, so whatever is proved holds for every history.

/// The read of this round found the head without a mark.
pub uninterp spec fn bare(round: u64) -> bool;
/// The due was armed after the read of this round.
pub uninterp spec fn armed(round: u64) -> bool;
/// The mark of this order stands, and its due was armed before it.
pub uninterp spec fn marked() -> bool;

pub open spec fn answered<E>(ask: Ask, told: Told<E>) -> bool {
    match (ask, told) {
        (_, Told::Failed(_)) => true,
        (Ask::Read { .. }, Told::Stands) => marked(),
        (Ask::Read { round }, Told::Bare) => bare(round),
        (Ask::Arm { round }, Told::Done) => armed(round),
        // The port sets no mark but the one over the head of this round, whose due is armed.
        (Ask::Mark { round }, Told::Stands) => bare(round) && armed(round) ==> marked(),
        (Ask::Mark { .. }, Told::Moved) => true,
        _ => false,
    }
}

impl MarkRun {
    /// The run waits for the answer to `ask`, and what `ask` stands on is known.
    pub closed spec fn asks(self, ask: Ask) -> bool {
        match (self.stage, ask) {
            (Stage::Read, Ask::Read { round }) => round == self.round,
            (Stage::Arm, Ask::Arm { round }) => round == self.round && bare(round),
            (Stage::Mark, Ask::Mark { round }) => round == self.round && bare(round) && armed(round),
            _ => false,
        }
    }

    pub closed spec fn rest(self) -> (nat, nat) {
        (self.round as nat, match self.stage { Stage::Read => 2, Stage::Arm => 1, Stage::Mark => 0 })
    }

    /// No mark is set over a head whose due was not armed after it was read.
    pub proof fn no_mark_without_its_due(self, round: u64)
        requires self.asks(Ask::Mark { round }),
        ensures bare(round), armed(round),
    {
    }
}

pub open spec fn true_of<E>(end: End<E>) -> bool {
    match end {
        Ok(_) => marked(),
        Err(Refusal::Stray) => false,
        Err(_) => true,
    }
}

impl<E> Law<Ask, Told<E>, End<E>> for MarkRun {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Ask) -> bool { self.asks(request) }

    open spec fn answers(request: Ask, answer: Told<E>) -> bool { answered(request, answer) }

    open spec fn meets(_goal: (), end: End<E>) -> bool { true_of(end) }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

} // verus!

/// The way to the mark in at most `rounds` rounds after the first.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures leads::<Ask, Told<E>, End<E>, MarkRun>(out, ()),
))]
pub fn begin<E>(rounds: u64) -> Step<E> { Next::Ask(Ask::Read { round: rounds }, MarkRun { round: rounds, stage: Stage::Read }) }

#[cfg(not(verus_keep_ghost))]
impl<E> Law<Ask, Told<E>, End<E>> for MarkRun {}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<E> Plan<Ask, Told<E>, End<E>> for MarkRun {
    #[allow(clippy::arithmetic_side_effects, reason = "Verus proves the difference in range.")]
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures answer matches Told::Failed(cause)
            ==> out == Next::<Ask, MarkRun, End<E>>::Done(Err(Refusal::Failed(cause))),
    ))]
    fn step(self, answer: Told<E>) -> Step<E> {
        let round = self.round;
        match (self.stage, answer) {
            (_, Told::Failed(why)) => Next::Done(Err(Refusal::Failed(why))),
            (Stage::Read, Told::Stands) | (Stage::Mark, Told::Stands) => Next::Done(Ok(())),
            (Stage::Read, Told::Bare) => Next::Ask(Ask::Arm { round }, MarkRun { round, stage: Stage::Arm }),
            (Stage::Arm, Told::Done) => Next::Ask(Ask::Mark { round }, MarkRun { round, stage: Stage::Mark }),
            (Stage::Mark, Told::Moved) => if round == 0 {
                Next::Done(Err(Refusal::Busy))
            } else {
                Next::Ask(Ask::Read { round: round - 1 }, MarkRun { round: round - 1, stage: Stage::Read })
            },
            _ => Next::Done(Err(Refusal::Stray)),
        }
    }
}
