//! What the repeat of a restore order is told from the records, without the reads.
//!
//! A restore that the head shows is answered from its receipt, and one that went back only once the timers of the restored
//! head are in step: an earlier attempt can have stopped between the two. "No such restore" is said only when both kinds of
//! record were read. A read that failed says nothing, so the caller asks again.
//! `verification/verus/answer_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use {rtdb_effects::plan::contract::{Law, leads}, vstd::prelude::*};

pub enum Ask {
    /// Read whether the head shows a stamp of this order. A stamp undoes nothing, so it leaves the timers as they are.
    Stamp,
    /// Read whether the head shows a rewind of this order.
    Rewind,
    /// Say whether this pool still keeps the database's timers.
    Keeps,
    /// Bring the timers in step with the head.
    Timers,
}

pub enum Told<E> {
    Done,
    Yes(bool),
    Failed(E),
}

/// What the head shows of the order.
pub enum Shown {
    Stamp,
    Rewind,
    Nothing,
}

pub enum Refusal<E> {
    Failed(E),
    /// An answer belongs to another step.
    Stray,
}

enum Stage {
    Stamp,
    Rewind,
    Keeps,
    Timers,
}

/// The answer to one repeat, waiting for one read.
pub struct AnswerRun {
    stage: Stage,
}

type End<E> = Result<Shown, Refusal<E>>;
type Step<E> = Next<Ask, AnswerRun, End<E>>;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

// The facts about the order. They have no definition, so whatever is proved holds for every history.

pub uninterp spec fn stamped() -> bool;
pub uninterp spec fn rewound() -> bool;
/// This pool keeps the database's timers.
pub uninterp spec fn keeps() -> bool;
/// The timers are in step with the restored head.
pub uninterp spec fn in_step() -> bool;

pub open spec fn answered<E>(ask: Ask, told: Told<E>) -> bool {
    match (ask, told) {
        (_, Told::Failed(_)) => true,
        (Ask::Stamp, Told::Yes(yes)) => yes == stamped(),
        (Ask::Rewind, Told::Yes(yes)) => yes == rewound(),
        (Ask::Keeps, Told::Yes(yes)) => yes == keeps(),
        (Ask::Timers, Told::Done) => in_step(),
        _ => false,
    }
}

impl AnswerRun {
    /// The run waits for the answer to `ask`, and what `ask` stands on is known.
    pub closed spec fn asks(self, ask: Ask) -> bool {
        match (self.stage, ask) {
            (Stage::Stamp, Ask::Stamp) => true,
            (Stage::Rewind, Ask::Rewind) => !stamped(),
            (Stage::Keeps, Ask::Keeps) => rewound(),
            (Stage::Timers, Ask::Timers) => rewound() && keeps(),
            _ => false,
        }
    }

    pub closed spec fn rest(self) -> nat {
        match self.stage { Stage::Stamp => 3, Stage::Rewind => 2, Stage::Keeps => 1, Stage::Timers => 0 }
    }
}

pub open spec fn true_of<E>(end: End<E>) -> bool {
    match end {
        Ok(Shown::Stamp) => stamped(),
        Ok(Shown::Rewind) => rewound() && (keeps() ==> in_step()),
        Ok(Shown::Nothing) => !stamped() && !rewound(),
        Err(Refusal::Failed(_)) => true,
        Err(Refusal::Stray) => false,
    }
}

impl<E> Law<Ask, Told<E>, End<E>> for AnswerRun {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Ask) -> bool { self.asks(request) }

    open spec fn answers(request: Ask, answer: Told<E>) -> bool { answered(request, answer) }

    open spec fn meets(_goal: (), end: End<E>) -> bool { true_of(end) }

    open spec fn left(&self) -> (nat, nat) { (self.rest(), 0) }
}

} // verus!

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures leads::<Ask, Told<E>, End<E>, AnswerRun>(out, ()),
))]
pub fn begin<E>() -> Step<E> { Next::Ask(Ask::Stamp, AnswerRun { stage: Stage::Stamp }) }

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<E> Plan<Ask, Told<E>, End<E>> for AnswerRun {
    fn step(self, answer: Told<E>) -> Step<E> {
        match (self.stage, answer) {
            (_, Told::Failed(why)) => Next::Done(Err(Refusal::Failed(why))),
            (Stage::Stamp, Told::Yes(true)) => Next::Done(Ok(Shown::Stamp)),
            (Stage::Stamp, Told::Yes(false)) => Next::Ask(Ask::Rewind, AnswerRun { stage: Stage::Rewind }),
            (Stage::Rewind, Told::Yes(true)) => Next::Ask(Ask::Keeps, AnswerRun { stage: Stage::Keeps }),
            (Stage::Rewind, Told::Yes(false)) => Next::Done(Ok(Shown::Nothing)),
            (Stage::Keeps, Told::Yes(true)) => Next::Ask(Ask::Timers, AnswerRun { stage: Stage::Timers }),
            (Stage::Keeps, Told::Yes(false)) | (Stage::Timers, Told::Done) => Next::Done(Ok(Shown::Rewind)),
            _ => Next::Done(Err(Refusal::Stray)),
        }
    }
}
