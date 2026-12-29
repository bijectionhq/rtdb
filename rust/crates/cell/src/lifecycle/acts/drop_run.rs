//! The acts of a Drop, without their I/O. The turn of the database is held over all of them.
//!
//! What another caller left on the database is finished first, or withdrawn. One that a Drop already ended is told as it was
//! ended, and its records are completed. Any other one is ended only under an order that was made over the standing that was
//! read, for the database whose holds were listed. `verification/verus/drop_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan, contract::Law};
#[cfg(all(verus_keep_ghost, cell_model))]
use {rtdb_effects::plan::contract::{fewer, leads}, vstd::prelude::*};

/// One act of a Drop. `B` is the head as it was read, `D` the same with the dues that its end leaves, and `C` the
/// checked seal.
pub enum Act<B, D, C> {
    /// Finish or withdraw what another caller left.
    Settle,
    Read,
    /// Derive the dues of the dropped database, and judge the order against the standing.
    Derive(B),
    /// Complete the Drop that already ended the database.
    Finish(D),
    /// Check that the holds of this database were listed and that its standing takes the End, and make the seal.
    Check(D),
    /// Send the End.
    Seal(C),
}

/// What the standing that was read says to the order.
#[derive(Clone, Copy)]
pub enum Found {
    /// A Drop ended it.
    Dropped,
    /// It ended in another way.
    Over,
    /// `observed`: the order was made over this standing.
    Open { observed: bool },
}

/// What came of an act. `O` is what the caller is told of the Drop, and `F` says why an act failed.
pub enum Told<B, D, C, O, F> {
    Settled,
    Read(B),
    Derived { found: Found, due: D },
    Finished(O),
    Checked(C),
    Sealed(O),
    /// The act failed, and nothing says that it did not land.
    Failed(F),
}

pub enum Unfinished<F> {
    /// The order was not made over the standing that was read.
    Unobserved,
    /// The answer belongs to another act.
    Unsettled,
    Failed(F),
}

#[derive(Clone, Copy)]
pub enum Stage {
    Settling,
    Reading,
    Deriving,
    Finishing,
    Checking,
    Sealing,
}

/// A Drop that waits for the answer to one act.
pub struct DropRun {
    pub stage: Stage,
}

pub type Turn<B, D, C, O, F> = Next<Act<B, D, C>, DropRun, Result<O, Unfinished<F>>>;

#[cfg(all(verus_keep_ghost, cell_model))]
verus! {

// The facts about the database. They have no definition, so whatever is proved holds for every history.

/// `head` was read under this turn, after what another caller left was ended.
pub uninterp spec fn stands<T>(head: T) -> bool;
/// The order was made over the standing of `head`.
pub uninterp spec fn ordered<T>(head: T) -> bool;
/// `head` ended, and not by a Drop.
pub uninterp spec fn over<T>(head: T) -> bool;
/// `seal` ends the head that was read, and carries an order that was made over that head, for a database whose holds were
/// listed.
pub uninterp spec fn admitted<C>(seal: C) -> bool;
/// A Drop ended the database, its records are written, and `outcome` tells it.
pub uninterp spec fn dropped<O>(outcome: O) -> bool;

pub open spec fn answered<B, D, C, O, F>(act: Act<B, D, C>, told: Told<B, D, C, O, F>) -> bool {
    match (act, told) {
        (_, Told::Failed(_)) => true,
        (Act::Settle, Told::Settled) => true,
        (Act::Read, Told::Read(base)) => stands(base),
        (Act::Derive(base), Told::Derived { found, due }) => {
            &&& stands(base) ==> stands(due)
            &&& found matches Found::Open { observed } ==> observed == ordered(due)
            &&& found is Over ==> over(due)
        },
        (Act::Finish(_), Told::Finished(outcome)) => dropped(outcome),
        // An ended standing takes no second End, so its check has no such answer.
        (Act::Check(due), Told::Checked(seal)) => !over(due) && (stands(due) && ordered(due) ==> admitted(seal)),
        (Act::Seal(_), Told::Sealed(outcome)) => dropped(outcome),
        _ => false,
    }
}

pub open spec fn next<B, D, C, O, F>(act: Act<B, D, C>, stage: Stage) -> Turn<B, D, C, O, F> {
    Next::Ask(act, DropRun { stage })
}

pub open spec fn fails<B, D, C, O, F>(why: Unfinished<F>) -> Turn<B, D, C, O, F> { Next::Done(Err(why)) }

/// What follows the judgement of the standing.
pub open spec fn judged<B, D, C, O, F>(found: Found, due: D) -> Turn<B, D, C, O, F> {
    match found {
        Found::Dropped => next(Act::Finish(due), Stage::Finishing),
        Found::Open { observed: false } => fails(Unfinished::Unobserved),
        Found::Open { observed: true } | Found::Over => next(Act::Check(due), Stage::Checking),
    }
}

impl DropRun {
    /// The run waits for the answer to `act`, and what `act` stands on is known.
    pub open spec fn asks<B, D, C>(self, act: Act<B, D, C>) -> bool {
        match (self.stage, act) {
            (Stage::Settling, Act::Settle) => true,
            (Stage::Reading, Act::Read) => true,
            (Stage::Deriving, Act::Derive(base)) => stands(base),
            (Stage::Finishing, Act::Finish(_)) => true,
            (Stage::Checking, Act::Check(due)) => stands(due) && (ordered(due) || over(due)),
            (Stage::Sealing, Act::Seal(seal)) => admitted(seal),
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (0, match self.stage {
            Stage::Settling => 4,
            Stage::Reading => 3,
            Stage::Deriving => 2,
            Stage::Checking => 1,
            Stage::Finishing => 0,
            Stage::Sealing => 0,
        })
    }
}

impl<B, D, C, O, F> Law<Act<B, D, C>, Told<B, D, C, O, F>, Result<O, Unfinished<F>>> for DropRun {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Act<B, D, C>) -> bool { self.asks(request) }

    open spec fn answers(request: Act<B, D, C>, answer: Told<B, D, C, O, F>) -> bool { answered(request, answer) }

    /// The caller is told a Drop only if one ended the database.
    open spec fn meets(goal: (), end: Result<O, Unfinished<F>>) -> bool {
        match end {
            Ok(outcome) => dropped(outcome),
            Err(_) => true,
        }
    }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

/// Drops the database whose turn the caller holds.
#[cfg_attr(all(verus_keep_ghost, cell_model), verus_spec(out =>
    ensures
        leads::<Act<B, D, C>, Told<B, D, C, O, F>, Result<O, Unfinished<F>>, DropRun>(out, ()),
        out == next::<B, D, C, O, F>(Act::Settle, Stage::Settling),
))]
pub fn begin<B, D, C, O, F>() -> Turn<B, D, C, O, F> {
    Next::Ask(Act::Settle, DropRun { stage: Stage::Settling })
}

#[cfg_attr(all(verus_keep_ghost, cell_model), verus_verify)]
impl DropRun {
    /// The next act after `told`, or the end.
    #[cfg_attr(all(verus_keep_ghost, cell_model), verus_spec(out =>
        ensures
            forall|act: Act<B, D, C>| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<Act<B, D, C>, Told<B, D, C, O, F>, Result<O, Unfinished<F>>, DropRun>(out, ()),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            match (self.stage, told) {
                (Stage::Settling, Told::Settled) => out == next::<B, D, C, O, F>(Act::Read, Stage::Reading),
                (_, Told::Failed(why)) => out == fails::<B, D, C, O, F>(Unfinished::Failed(why)),
                (Stage::Reading, Told::Read(base)) => out == next::<B, D, C, O, F>(Act::Derive(base), Stage::Deriving),
                (Stage::Deriving, Told::Derived { found, due }) => out == judged::<B, D, C, O, F>(found, due),
                (Stage::Checking, Told::Checked(seal)) => out == next::<B, D, C, O, F>(Act::Seal(seal), Stage::Sealing),
                (Stage::Finishing, Told::Finished(outcome)) =>
                    out == Next::<Act<B, D, C>, DropRun, Result<O, Unfinished<F>>>::Done(Ok(outcome)),
                (Stage::Sealing, Told::Sealed(outcome)) =>
                    out == Next::<Act<B, D, C>, DropRun, Result<O, Unfinished<F>>>::Done(Ok(outcome)),
                _ => out == fails::<B, D, C, O, F>(Unfinished::Unsettled),
            },
    ))]
    pub fn on<B, D, C, O, F>(self, told: Told<B, D, C, O, F>) -> Turn<B, D, C, O, F> {
        match (self.stage, told) {
            (Stage::Settling, Told::Settled) => Next::Ask(Act::Read, DropRun { stage: Stage::Reading }),
            (_, Told::Failed(why)) => Next::Done(Err(Unfinished::Failed(why))),
            (Stage::Reading, Told::Read(base)) => Next::Ask(Act::Derive(base), DropRun { stage: Stage::Deriving }),
            (Stage::Deriving, Told::Derived { found, due }) => match found {
                Found::Dropped => Next::Ask(Act::Finish(due), DropRun { stage: Stage::Finishing }),
                Found::Open { observed: false } => Next::Done(Err(Unfinished::Unobserved)),
                Found::Open { observed: true } | Found::Over =>
                    Next::Ask(Act::Check(due), DropRun { stage: Stage::Checking }),
            },
            (Stage::Checking, Told::Checked(seal)) => Next::Ask(Act::Seal(seal), DropRun { stage: Stage::Sealing }),
            (Stage::Finishing, Told::Finished(outcome)) => Next::Done(Ok(outcome)),
            (Stage::Sealing, Told::Sealed(outcome)) => Next::Done(Ok(outcome)),
            _ => Next::Done(Err(Unfinished::Unsettled)),
        }
    }
}

#[cfg(not(verus_keep_ghost))]
impl<B, D, C, O, F> Law<Act<B, D, C>, Told<B, D, C, O, F>, Result<O, Unfinished<F>>> for DropRun {}

#[cfg(all(verus_keep_ghost, not(cell_model)))]
#[verifier::external]
mod external_law {
    use super::{Act, DropRun, Law, Told, Unfinished};
    use vstd::prelude::*;
    verus! {
        #[verifier::external]
        impl<B, D, C, O, F> Law<Act<B, D, C>, Told<B, D, C, O, F>, Result<O, Unfinished<F>>> for DropRun {
            type Goal = ();
            open spec fn goal(&self) -> () { () }
            open spec fn awaits(&self, _request: Act<B, D, C>) -> bool { false }
            open spec fn answers(_request: Act<B, D, C>, _answer: Told<B, D, C, O, F>) -> bool { false }
            open spec fn meets(_goal: (), _end: Result<O, Unfinished<F>>) -> bool { false }
            open spec fn left(&self) -> (nat, nat) { (0, 0) }
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, cell_model), verus_verify)]
impl<B, D, C, O, F> Plan<Act<B, D, C>, Told<B, D, C, O, F>, Result<O, Unfinished<F>>> for DropRun {
    fn step(self, answer: Told<B, D, C, O, F>) -> Turn<B, D, C, O, F> {
        self.on(answer)
    }
}
