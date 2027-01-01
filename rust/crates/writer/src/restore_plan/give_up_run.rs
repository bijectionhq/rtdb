//! How a restore is given up, without the calls.
//!
//! The word that it was given up is stored where its receipt would stand, and that place is written once. So whichever comes
//! first decides, and an attempt that still runs shows nothing after the word. The head is released from the mark only behind
//! the word: a mark that goes first would let a repeat restore again what the operator was told is over.
//! `verification/verus/give_up_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_run_plan::{Next, Plan, contract::Law};
#[cfg(verus_keep_ghost)]
use {rtdb_run_plan::contract::leads, vstd::prelude::*};

pub enum Ask {
    /// Say whether this restore can be given up.
    Judge,
    /// Store the word in the place of the receipt.
    Word,
    /// Take the restore's mark from the head.
    Release,
}

pub enum Told<E> {
    Done,
    /// It can: its own segment is proven lost, or it was refused for good and hides no head.
    Open,
    /// It can't, or it needs no such word. Another act ends it.
    Settles,
    /// The act failed, or the restore has its receipt.
    Failed(E),
}

pub enum Refusal<E> {
    Failed(E),
    /// An answer belongs to another step.
    Stray,
}

enum Stage {
    Judge,
    Word,
    Release,
}

/// The way of one restore to its end, waiting for one answer. `hidden` says that it hides the head.
pub struct GiveUpRun {
    hidden: bool,
    stage: Stage,
}

/// Whether the restore was given up.
type End<E> = Result<bool, Refusal<E>>;
type Step<E> = Next<Ask, GiveUpRun, End<E>>;

#[cfg(verus_keep_ghost)]
verus! {

// The facts about the restore. They have no definition, so whatever is proved holds for every history.

/// The restore may be given up, by the loss of its segment or by its own refusal.
pub uninterp spec fn open() -> bool;
/// Another act ends the restore, or there is none.
pub uninterp spec fn settles() -> bool;
/// The word stands under the restore's key, so no receipt ever does.
pub uninterp spec fn worded() -> bool;
/// The head has no mark of the restore.
pub uninterp spec fn released() -> bool;

pub open spec fn answered<E>(ask: Ask, told: Told<E>) -> bool {
    match (ask, told) {
        (_, Told::Failed(_)) => true,
        (Ask::Judge, Told::Open) => open(),
        (Ask::Judge, Told::Settles) => settles(),
        (Ask::Word, Told::Done) => worded(),
        (Ask::Release, Told::Done) => released(),
        _ => false,
    }
}

impl GiveUpRun {
    pub closed spec fn hides(self) -> bool { self.hidden }

    /// The run waits for the answer to `ask`, and what `ask` stands on is known.
    pub closed spec fn asks(self, ask: Ask) -> bool {
        match (self.stage, ask) {
            (Stage::Judge, Ask::Judge) => true,
            (Stage::Word, Ask::Word) => open(),
            (Stage::Release, Ask::Release) => self.hidden && open() && worded(),
            _ => false,
        }
    }

    pub closed spec fn rest(self) -> nat { match self.stage { Stage::Judge => 2, Stage::Word => 1, Stage::Release => 0 } }

    /// The mark goes only behind the word.
    pub proof fn no_mark_goes_before_the_word(self)
        requires self.asks(Ask::Release),
        ensures open(), worded(),
    {
    }
}

pub open spec fn true_of<E>(hidden: bool, end: End<E>) -> bool {
    match end {
        Ok(true) => open() && worded() && (hidden ==> released()),
        Ok(false) => settles(),
        Err(Refusal::Failed(_)) => true,
        Err(Refusal::Stray) => false,
    }
}

impl<E> Law<Ask, Told<E>, End<E>> for GiveUpRun {
    type Goal = bool;

    open spec fn goal(&self) -> bool { self.hides() }

    open spec fn awaits(&self, request: Ask) -> bool { self.asks(request) }

    open spec fn answers(request: Ask, answer: Told<E>) -> bool { answered(request, answer) }

    open spec fn meets(hidden: bool, end: End<E>) -> bool { true_of(hidden, end) }

    open spec fn left(&self) -> (nat, nat) { (self.rest(), 0) }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures leads::<Ask, Told<E>, End<E>, GiveUpRun>(out, hidden),
))]
pub fn begin<E>(hidden: bool) -> Step<E> { Next::Ask(Ask::Judge, GiveUpRun { hidden, stage: Stage::Judge }) }

#[cfg(not(verus_keep_ghost))]
impl<E> Law<Ask, Told<E>, End<E>> for GiveUpRun {}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<E> Plan<Ask, Told<E>, End<E>> for GiveUpRun {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures answer matches Told::Failed(cause)
            ==> out == Next::<Ask, GiveUpRun, End<E>>::Done(Err(Refusal::Failed(cause))),
    ))]
    fn step(self, answer: Told<E>) -> Step<E> {
        let hidden = self.hidden;
        match (self.stage, answer) {
            (_, Told::Failed(why)) => Next::Done(Err(Refusal::Failed(why))),
            (Stage::Judge, Told::Settles) => Next::Done(Ok(false)),
            (Stage::Judge, Told::Open) => Next::Ask(Ask::Word, GiveUpRun { hidden, stage: Stage::Word }),
            (Stage::Word, Told::Done) => if hidden {
                Next::Ask(Ask::Release, GiveUpRun { hidden, stage: Stage::Release })
            } else {
                Next::Done(Ok(true))
            },
            (Stage::Release, Told::Done) => Next::Done(Ok(true)),
            _ => Next::Done(Err(Refusal::Stray)),
        }
    }
}
