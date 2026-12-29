//! One attempt to change the row of a database's key leases, without its I/O.
//!
//! `verification/verus/lease_edit_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan, contract::Law};
#[cfg(verus_keep_ghost)]
use {rtdb_effects::plan::contract::{fewer, leads}, vstd::prelude::*};

/// One act. `H` is the row as it was read, with the change made.
pub enum Act<H> {
    /// Read the row and make the change.
    Read,
    /// Store the row over the write that was read.
    Store(H),
}

/// What came of an act. `F` says why one failed.
pub enum Told<H, F> {
    /// The row takes no change any more.
    Sealed,
    /// The row already says what the change would.
    Same,
    /// The row as it should be now.
    Changed(H),
    /// Somebody else changed the row after it was read.
    Moved,
    Stored,
    /// The act failed. Nothing says that it did not land.
    Failed(F),
}

pub enum Unfinished<F> {
    Sealed,
    /// Somebody else was faster. The next attempt reads the row again.
    Moved,
    /// The answer belongs to another act.
    Mismatch,
    Failed(F),
}

pub enum Stage {
    Reading,
    Storing,
}

/// An attempt that waits for the answer to one act.
pub struct LeaseEditRun {
    pub stage: Stage,
}

pub type End<F> = Result<(), Unfinished<F>>;
pub type Turn<H, F> = Next<Act<H>, LeaseEditRun, End<F>>;

/// A lost comparison can be retried. Only these failures leave the retry loop.
pub enum Stop<F> {
    Sealed,
    Mismatch,
    Failed(F),
}

/// Keep the edited row paired with the tag of the read that supplied it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    same ==> out == Told::<H, F>::Same,
    !same ==> out == Told::<H, F>::Changed(row),
))]
pub fn edit_step<H, F>(same: bool, row: H) -> Told<H, F> {
    if same { Told::Same } else { Told::Changed(row) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    stored ==> out == Told::<H, F>::Stored,
    !stored ==> out == Told::<H, F>::Moved,
))]
pub fn store_step<H, F>(stored: bool) -> Told<H, F> {
    if stored { Told::Stored } else { Told::Moved }
}

/// Only a lost comparison asks for a fresh read, never an ambiguous store error.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match end {
    Ok(()) => out == Some(Ok(())),
    Err(Unfinished::Moved) => out is None,
    Err(Unfinished::Sealed) => out == Some(Err(Stop::<F>::Sealed)),
    Err(Unfinished::Mismatch) => out == Some(Err(Stop::<F>::Mismatch)),
    Err(Unfinished::Failed(error)) => out == Some(Err(Stop::<F>::Failed(error))),
}))]
pub fn retry_step<F>(end: End<F>) -> Option<Result<(), Stop<F>>> {
    match end {
        Ok(()) => Some(Ok(())),
        Err(Unfinished::Moved) => None,
        Err(Unfinished::Sealed) => Some(Err(Stop::Sealed)),
        Err(Unfinished::Mismatch) => Some(Err(Stop::Mismatch)),
        Err(Unfinished::Failed(error)) => Some(Err(Stop::Failed(error))),
    }
}

#[cfg(verus_keep_ghost)]
verus! {

// The facts about the row at hand. They have no definition, so whatever is proved holds for every history.

/// The stored row says what the change asks for.
pub uninterp spec fn stands() -> bool;

pub open spec fn answered<H, F>(act: Act<H>, told: Told<H, F>) -> bool {
    match (act, told) {
        (_, Told::Failed(_)) => true,
        (Act::Read, Told::Sealed) => true,
        (Act::Read, Told::Same) => stands(),
        (Act::Read, Told::Changed(_)) => true,
        (Act::Store(_), Told::Moved) => true,
        (Act::Store(_), Told::Stored) => stands(),
        _ => false,
    }
}

pub open spec fn asked<H, F>(act: Act<H>, stage: Stage) -> Turn<H, F> { Next::Ask(act, LeaseEditRun { stage }) }

pub open spec fn ended<H, F>(end: End<F>) -> Turn<H, F> { Next::Done(end) }

impl LeaseEditRun {
    /// The run waits for the answer to `act`, and what `act` stands on is known.
    pub open spec fn asks<H>(self, act: Act<H>) -> bool {
        match (self.stage, act) {
            (Stage::Reading, Act::Read) => true,
            (Stage::Storing, Act::Store(_)) => true,
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (0, match self.stage {
            Stage::Reading => 1,
            Stage::Storing => 0,
        })
    }
}

impl<H, F> Law<Act<H>, Told<H, F>, End<F>> for LeaseEditRun {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Act<H>) -> bool { self.asks(request) }

    open spec fn answers(request: Act<H>, answer: Told<H, F>) -> bool { answered(request, answer) }

    open spec fn meets(goal: (), end: End<F>) -> bool { end is Ok ==> stands() }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        leads::<Act<H>, Told<H, F>, End<F>, LeaseEditRun>(out, ()),
        out == asked::<H, F>(Act::Read, Stage::Reading),
))]
pub fn begin<H, F>() -> Turn<H, F> {
    Next::Ask(Act::Read, LeaseEditRun { stage: Stage::Reading })
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl LeaseEditRun {
    /// The next act after `told`, or the end.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            forall|act: Act<H>| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<Act<H>, Told<H, F>, End<F>, LeaseEditRun>(out, ()),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            match (self.stage, told) {
                (Stage::Reading, Told::Sealed) => out == ended::<H, F>(Err(Unfinished::Sealed)),
                (Stage::Reading, Told::Same) => out == ended::<H, F>(Ok(())),
                (Stage::Reading, Told::Changed(row)) => out == asked::<H, F>(Act::Store(row), Stage::Storing),
                (Stage::Storing, Told::Moved) => out == ended::<H, F>(Err(Unfinished::Moved)),
                (Stage::Storing, Told::Stored) => out == ended::<H, F>(Ok(())),
                (_, Told::Failed(why)) => out == ended::<H, F>(Err(Unfinished::Failed(why))),
                _ => out == ended::<H, F>(Err(Unfinished::Mismatch)),
            },
    ))]
    pub fn on<H, F>(self, told: Told<H, F>) -> Turn<H, F> {
        match (self.stage, told) {
            (Stage::Reading, Told::Sealed) => Next::Done(Err(Unfinished::Sealed)),
            (Stage::Reading, Told::Same) => Next::Done(Ok(())),
            (Stage::Reading, Told::Changed(row)) => Next::Ask(Act::Store(row), LeaseEditRun { stage: Stage::Storing }),
            (Stage::Storing, Told::Moved) => Next::Done(Err(Unfinished::Moved)),
            (Stage::Storing, Told::Stored) => Next::Done(Ok(())),
            (_, Told::Failed(why)) => Next::Done(Err(Unfinished::Failed(why))),
            (_, _) => Next::Done(Err(Unfinished::Mismatch)),
        }
    }
}

#[cfg(not(verus_keep_ghost))]
impl<H, F> Law<Act<H>, Told<H, F>, End<F>> for LeaseEditRun {}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<H, F> Plan<Act<H>, Told<H, F>, End<F>> for LeaseEditRun {
    fn step(self, answer: Told<H, F>) -> Turn<H, F> {
        self.on(answer)
    }
}
