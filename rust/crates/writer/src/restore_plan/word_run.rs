//! How the word that a restore was given up is stored, without the calls.
//!
//! The word and the receipt share one key, which is written once. So a refused write of the word says nothing by itself:
//! only a receipt that was read there says that the restore is decided. And the word counts only once durable keys open it,
//! because nobody could tell it from a damaged receipt before. `verification/verus/word_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_run_plan::{Next, Plan, contract::Law};
#[cfg(verus_keep_ghost)]
use {rtdb_run_plan::contract::leads, vstd::prelude::*};

pub enum Ask {
    /// Require that no writer is awake, and that the parked head opens that the restore would replace.
    Base,
    /// Store the word under the order's key.
    Store,
    /// Read what stands under that key.
    Look,
    /// Make the keys durable that open the word.
    Keys,
}

pub enum Told<E> {
    Done,
    /// The answer to [`Ask::Look`]: whether the receipt of the restore stands there.
    Receipt(bool),
    /// The act failed, or nobody answered.
    Failed(E),
}

pub enum Refusal<E> {
    Failed(E),
    /// The restore has its receipt, so it is decided and nobody gives it up.
    Decided,
    /// An answer belongs to another step.
    Stray,
}

/// The way of the word into the store, waiting for one answer.
pub enum WordRun<E> {
    Base,
    Store,
    /// The word was not taken, for this reason.
    Look { why: E },
    Keys,
}

type End<E> = Result<(), Refusal<E>>;
type Step<E> = Next<Ask, WordRun<E>, End<E>>;

#[cfg(verus_keep_ghost)]
verus! {

// The facts about the order's key. They have no definition, so whatever is proved holds for every history.

/// No writer is awake, and the head that the restore would replace opens.
pub uninterp spec fn based() -> bool;
/// The word stands under the order's key, so no receipt ever does.
pub uninterp spec fn worded() -> bool;
/// Durable keys open the word.
pub uninterp spec fn keyed() -> bool;
/// The receipt of the restore stands under the order's key.
pub uninterp spec fn decided() -> bool;

pub open spec fn answered<E>(ask: Ask, told: Told<E>) -> bool {
    match (ask, told) {
        (_, Told::Failed(_)) => true,
        (Ask::Base, Told::Done) => based(),
        (Ask::Store, Told::Done) => worded(),
        (Ask::Look, Told::Receipt(stands)) => stands ==> decided(),
        (Ask::Keys, Told::Done) => keyed(),
        _ => false,
    }
}

impl<E> WordRun<E> {
    pub open spec fn asks(self, ask: Ask) -> bool {
        match (self, ask) {
            (WordRun::Base, Ask::Base) => true,
            (WordRun::Store, Ask::Store) => based(),
            (WordRun::Look { .. }, Ask::Look) => based(),
            (WordRun::Keys, Ask::Keys) => based() && worded(),
            _ => false,
        }
    }

    pub open spec fn rest(self) -> nat {
        match self { WordRun::Base => 2, WordRun::Store => 1, WordRun::Look { .. } => 0, WordRun::Keys => 0 }
    }
}

pub open spec fn true_of<E>(end: End<E>) -> bool {
    match end {
        Ok(_) => based() && worded() && keyed(),
        Err(Refusal::Failed(_)) => true,
        Err(Refusal::Decided) => decided(),
        Err(Refusal::Stray) => false,
    }
}

impl<E> Law<Ask, Told<E>, End<E>> for WordRun<E> {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Ask) -> bool { self.asks(request) }

    open spec fn answers(request: Ask, answer: Told<E>) -> bool { answered(request, answer) }

    open spec fn meets(_goal: (), end: End<E>) -> bool { true_of(end) }

    open spec fn left(&self) -> (nat, nat) { (self.rest(), 0) }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures leads::<Ask, Told<E>, End<E>, WordRun<E>>(out, ()),
))]
pub fn begin<E>() -> Step<E> { Next::Ask(Ask::Base, WordRun::Base) }

#[cfg(not(verus_keep_ghost))]
impl<E> Law<Ask, Told<E>, End<E>> for WordRun<E> {}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<E> Plan<Ask, Told<E>, End<E>> for WordRun<E> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            (self, answer) matches (WordRun::Store, Told::Failed(cause))
                ==> out == Next::Ask(Ask::Look, WordRun::Look { why: cause }),
            (self, answer) matches (WordRun::Look { why: cause }, Told::Receipt(false))
                ==> out == Next::<Ask, WordRun<E>, End<E>>::Done(Err(Refusal::Failed(cause))),
    ))]
    fn step(self, answer: Told<E>) -> Step<E> {
        match (self, answer) {
            (WordRun::Base, Told::Done) => Next::Ask(Ask::Store, WordRun::Store),
            (WordRun::Store, Told::Done) => Next::Ask(Ask::Keys, WordRun::Keys),
            // Another word can stand there, or the store did not answer. A look tells which.
            (WordRun::Store, Told::Failed(why)) => Next::Ask(Ask::Look, WordRun::Look { why }),
            (WordRun::Look { .. }, Told::Receipt(true)) => Next::Done(Err(Refusal::Decided)),
            (WordRun::Look { why }, Told::Receipt(false)) => Next::Done(Err(Refusal::Failed(why))),
            (WordRun::Keys, Told::Done) => Next::Done(Ok(())),
            (_, Told::Failed(why)) => Next::Done(Err(Refusal::Failed(why))),
            _ => Next::Done(Err(Refusal::Stray)),
        }
    }
}
