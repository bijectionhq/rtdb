//! How one attempt of an erase job comes to send its keyring swaps, against the disposal of the issuer, without its I/O.
//!
//! The attempt stores its intent, which names every keyring that it may change and until when. Then it asks whether its erase
//! ended: the ledger retired it, or the disposal ended every erase of the issuer. The disposal reads the intents after each of
//! these (`collection/end_run.rs`). So whichever comes second sees the other: an intent that stood before is closed, and a
//! later one stops here. While a relative still reads the files there is no mark, and an attempt for an erase that is not
//! retired goes on.
//! `verification/verus/swap_or_mark` proves both sides together, over every order of their steps.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use {rtdb_effects::plan::contract::{Law, fewer, leads}, vstd::prelude::*};

/// One act of an attempt before its first swap.
pub enum Act {
    /// Store the intent.
    Announce,
    /// Read whether the erase is retired, or every erase of the issuer ended.
    Ask,
}

/// What came of an act.
pub enum Told<F> {
    Announced,
    Ended(bool),
    /// The act failed, and nothing says that it did not land.
    Failed(F),
}

pub enum Unfinished<F> {
    /// The erase is retired, or the disposal of the issuer ended its erases.
    Ended,
    /// The answer belongs to another act.
    Unsettled,
    Failed(F),
}

pub enum Stage {
    Announcing,
    /// The intent stands.
    Asking,
}

pub struct SendRun {
    pub stage: Stage,
}

/// The end `Ok` lets the attempt send its swaps.
pub type Turn<F> = Next<Act, SendRun, Result<(), Unfinished<F>>>;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

// The facts about the attempt. They have no definition, so whatever is proved holds for every history.

/// The intent stands.
pub uninterp spec fn announced() -> bool;
/// The erase was open at a time when the intent stood already.
pub uninterp spec fn open_since() -> bool;

pub open spec fn answered<F>(act: Act, told: Told<F>) -> bool {
    match (act, told) {
        (_, Told::Failed(_)) => true,
        (Act::Announce, Told::Announced) => announced(),
        (Act::Ask, Told::Ended(ended)) => !ended ==> open_since(),
        _ => false,
    }
}

pub open spec fn next<F>(act: Act, stage: Stage) -> Turn<F> { Next::Ask(act, SendRun { stage }) }

pub open spec fn first<F>() -> Turn<F> { next(Act::Announce, Stage::Announcing) }

impl SendRun {
    pub open spec fn follows<F>(self, told: Told<F>) -> Turn<F> {
        match (self.stage, told) {
            (_, Told::Failed(why)) => Next::Done(Err(Unfinished::Failed(why))),
            (Stage::Announcing, Told::Announced) => next(Act::Ask, Stage::Asking),
            (Stage::Asking, Told::Ended(ended)) => if ended { Next::Done(Err(Unfinished::Ended)) } else { Next::Done(Ok(())) },
            _ => Next::Done(Err(Unfinished::Unsettled)),
        }
    }

    /// The run waits for the answer to `act`, and what `act` stands on is known.
    pub open spec fn asks(self, act: Act) -> bool {
        match (self.stage, act) {
            (Stage::Announcing, Act::Announce) => true,
            (Stage::Asking, Act::Ask) => announced(),
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (0, match self.stage {
            Stage::Announcing => 2,
            Stage::Asking => 1,
        })
    }
}

impl<F> Law<Act, Told<F>, Result<(), Unfinished<F>>> for SendRun {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Act) -> bool { self.asks(request) }

    open spec fn answers(request: Act, answer: Told<F>) -> bool { answered(request, answer) }

    /// No swap goes out before the disposal can find its intent.
    open spec fn meets(goal: (), end: Result<(), Unfinished<F>>) -> bool { end is Ok ==> announced() && open_since() }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

/// Begins one attempt.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        leads::<Act, Told<F>, Result<(), Unfinished<F>>, SendRun>(out, ()),
        out == first::<F>(),
))]
pub fn begin<F>() -> Turn<F> {
    Next::Ask(Act::Announce, SendRun { stage: Stage::Announcing })
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl SendRun {
    /// The next act after `told`, or the end.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            forall|act: Act| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<Act, Told<F>, Result<(), Unfinished<F>>, SendRun>(out, ()),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            out == self.follows(told),
    ))]
    pub fn on<F>(self, told: Told<F>) -> Turn<F> {
        match (self.stage, told) {
            (_, Told::Failed(why)) => Next::Done(Err(Unfinished::Failed(why))),
            (Stage::Announcing, Told::Announced) => Next::Ask(Act::Ask, SendRun { stage: Stage::Asking }),
            (Stage::Asking, Told::Ended(true)) => Next::Done(Err(Unfinished::Ended)),
            (Stage::Asking, Told::Ended(false)) => Next::Done(Ok(())),
            _ => Next::Done(Err(Unfinished::Unsettled)),
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<F> Plan<Act, Told<F>, Result<(), Unfinished<F>>> for SendRun {
    fn step(self, answer: Told<F>) -> Turn<F> {
        self.on(answer)
    }
}
