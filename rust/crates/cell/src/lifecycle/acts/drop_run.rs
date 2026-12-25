//! The acts of a Drop, without their I/O. The turn of the database is held over all of them.
//!
//! What another caller left on the head is finished first, or withdrawn. If a restore hides the head and cannot be finished,
//! the head under it is dropped only once it is proven that nobody can finish that restore. A head that a Drop already ended
//! is told as it was ended, and its records are completed. Any other one is ended only under an order that was made over the
//! standing that was read, for the database whose holds were listed. `verification/verus/drop_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use {rtdb_effects::plan::contract::{Law, fewer, leads}, vstd::prelude::*};

/// One act of a Drop. `B` is the head as it was read, `D` the same with the dues that its end leaves, `C` the checked seal, and
/// `F` says why an act failed.
pub enum Act<B, D, C, F> {
    /// Finish or withdraw what another caller left.
    Settle,
    /// Prove that nobody can finish the restore that hides the head. `unfinished` is the failure to finish it.
    Prove { unfinished: F },
    Read,
    /// Derive the dues of the dropped database, and judge the order against the standing.
    Derive { under_restore: bool, base: B },
    /// Complete the Drop that already ended the database.
    Finish(D),
    /// Check that the holds of this database were listed and that its standing takes the End, and make the seal.
    Check { under_restore: bool, due: D },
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

/// What came of an act. `O` is what the caller is told of the Drop.
pub enum Told<B, D, C, O, F> {
    Settled,
    /// The head under the restore that nobody can finish.
    Proved(B),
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
    Proving,
    Reading,
    Deriving { under_restore: bool },
    Finishing,
    Checking,
    Sealing,
}

/// A Drop that waits for the answer to one act.
pub struct DropRun {
    pub stage: Stage,
}

pub type Turn<B, D, C, O, F> = Next<Act<B, D, C, F>, DropRun, Result<O, Unfinished<F>>>;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

// The facts about the database. They have no definition, so whatever is proved holds for every history.

/// `head` was read under this turn, and no act of another caller hides it.
pub uninterp spec fn read_bare<T>(head: T) -> bool;
/// `head` stands under a restore, and it is proven that nobody can finish that one.
pub uninterp spec fn abandoned<T>(head: T) -> bool;
/// The order was made over the standing of `head`.
pub uninterp spec fn ordered<T>(head: T) -> bool;
/// `head` ended, and not by a Drop.
pub uninterp spec fn over<T>(head: T) -> bool;
/// `seal` ends the head that was read, takes along only a restore that nobody can finish, and carries an order that was made
/// over that head, for a database whose holds were listed.
pub uninterp spec fn admitted<C>(seal: C) -> bool;
/// A Drop ended the database, its records are written, and `outcome` tells it.
pub uninterp spec fn dropped<O>(outcome: O) -> bool;

/// What the End goes over.
pub open spec fn stands<T>(under_restore: bool, head: T) -> bool {
    if under_restore { abandoned(head) } else { read_bare(head) }
}

pub open spec fn answered<B, D, C, O, F>(act: Act<B, D, C, F>, told: Told<B, D, C, O, F>) -> bool {
    match (act, told) {
        (_, Told::Failed(_)) => true,
        (Act::Settle, Told::Settled) => true,
        (Act::Prove { .. }, Told::Proved(base)) => abandoned(base),
        (Act::Read, Told::Read(base)) => read_bare(base),
        (Act::Derive { under_restore, base }, Told::Derived { found, due }) => {
            &&& stands(under_restore, base) ==> stands(under_restore, due)
            &&& found matches Found::Open { observed } ==> observed == ordered(due)
            &&& found is Over ==> over(due)
        },
        (Act::Finish(_), Told::Finished(outcome)) => dropped(outcome),
        // An ended standing takes no second End, so its check has no such answer.
        (Act::Check { under_restore, due }, Told::Checked(seal)) =>
            !over(due) && (stands(under_restore, due) && ordered(due) ==> admitted(seal)),
        (Act::Seal(_), Told::Sealed(outcome)) => dropped(outcome),
        _ => false,
    }
}

pub open spec fn next<B, D, C, O, F>(act: Act<B, D, C, F>, stage: Stage) -> Turn<B, D, C, O, F> {
    Next::Ask(act, DropRun { stage })
}

pub open spec fn fails<B, D, C, O, F>(why: Unfinished<F>) -> Turn<B, D, C, O, F> { Next::Done(Err(why)) }

/// What follows the judgement of the standing.
pub open spec fn judged<B, D, C, O, F>(under_restore: bool, found: Found, due: D) -> Turn<B, D, C, O, F> {
    match found {
        Found::Dropped => next(Act::Finish(due), Stage::Finishing),
        Found::Open { observed: false } => fails(Unfinished::Unobserved),
        Found::Open { observed: true } | Found::Over => next(Act::Check { under_restore, due }, Stage::Checking),
    }
}

impl DropRun {
    /// The run waits for the answer to `act`, and what `act` stands on is known.
    pub open spec fn asks<B, D, C, F>(self, act: Act<B, D, C, F>) -> bool {
        match (self.stage, act) {
            (Stage::Settling, Act::Settle) => true,
            (Stage::Proving, Act::Prove { .. }) => true,
            (Stage::Reading, Act::Read) => true,
            (Stage::Deriving { under_restore: hidden }, Act::Derive { under_restore, base }) =>
                under_restore == hidden && stands(under_restore, base),
            (Stage::Finishing, Act::Finish(_)) => true,
            (Stage::Checking, Act::Check { under_restore, due }) => stands(under_restore, due) && (ordered(due) || over(due)),
            (Stage::Sealing, Act::Seal(seal)) => admitted(seal),
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (0, match self.stage {
            Stage::Settling => 5,
            Stage::Proving => 4,
            Stage::Reading => 4,
            Stage::Deriving { .. } => 3,
            Stage::Checking => 2,
            Stage::Finishing => 1,
            Stage::Sealing => 1,
        })
    }
}

impl<B, D, C, O, F> Law<Act<B, D, C, F>, Told<B, D, C, O, F>, Result<O, Unfinished<F>>> for DropRun {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Act<B, D, C, F>) -> bool { self.asks(request) }

    open spec fn answers(request: Act<B, D, C, F>, answer: Told<B, D, C, O, F>) -> bool { answered(request, answer) }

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
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        leads::<Act<B, D, C, F>, Told<B, D, C, O, F>, Result<O, Unfinished<F>>, DropRun>(out, ()),
        out == next::<B, D, C, O, F>(Act::Settle, Stage::Settling),
))]
pub fn begin<B, D, C, O, F>() -> Turn<B, D, C, O, F> {
    Next::Ask(Act::Settle, DropRun { stage: Stage::Settling })
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl DropRun {
    /// The next act after `told`, or the end.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            forall|act: Act<B, D, C, F>| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<Act<B, D, C, F>, Told<B, D, C, O, F>, Result<O, Unfinished<F>>, DropRun>(out, ()),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            match (self.stage, told) {
                (Stage::Settling, Told::Settled) => out == next::<B, D, C, O, F>(Act::Read, Stage::Reading),
                (Stage::Settling, Told::Failed(unfinished)) =>
                    out == next::<B, D, C, O, F>(Act::Prove { unfinished }, Stage::Proving),
                (_, Told::Failed(why)) => out == fails::<B, D, C, O, F>(Unfinished::Failed(why)),
                (Stage::Proving, Told::Proved(base)) => out == next::<B, D, C, O, F>(
                    Act::Derive { under_restore: true, base }, Stage::Deriving { under_restore: true }),
                (Stage::Reading, Told::Read(base)) => out == next::<B, D, C, O, F>(
                    Act::Derive { under_restore: false, base }, Stage::Deriving { under_restore: false }),
                (Stage::Deriving { under_restore }, Told::Derived { found, due }) =>
                    out == judged::<B, D, C, O, F>(under_restore, found, due),
                (Stage::Checking, Told::Checked(seal)) => out == next::<B, D, C, O, F>(Act::Seal(seal), Stage::Sealing),
                (Stage::Finishing, Told::Finished(outcome)) =>
                    out == Next::<Act<B, D, C, F>, DropRun, Result<O, Unfinished<F>>>::Done(Ok(outcome)),
                (Stage::Sealing, Told::Sealed(outcome)) =>
                    out == Next::<Act<B, D, C, F>, DropRun, Result<O, Unfinished<F>>>::Done(Ok(outcome)),
                _ => out == fails::<B, D, C, O, F>(Unfinished::Unsettled),
            },
    ))]
    pub fn on<B, D, C, O, F>(self, told: Told<B, D, C, O, F>) -> Turn<B, D, C, O, F> {
        match (self.stage, told) {
            (Stage::Settling, Told::Settled) => Next::Ask(Act::Read, DropRun { stage: Stage::Reading }),
            (Stage::Settling, Told::Failed(unfinished)) =>
                Next::Ask(Act::Prove { unfinished }, DropRun { stage: Stage::Proving }),
            (_, Told::Failed(why)) => Next::Done(Err(Unfinished::Failed(why))),
            (Stage::Proving, Told::Proved(base)) => Next::Ask(
                Act::Derive { under_restore: true, base }, DropRun { stage: Stage::Deriving { under_restore: true } },
            ),
            (Stage::Reading, Told::Read(base)) => Next::Ask(
                Act::Derive { under_restore: false, base }, DropRun { stage: Stage::Deriving { under_restore: false } },
            ),
            (Stage::Deriving { under_restore }, Told::Derived { found, due }) => match found {
                Found::Dropped => Next::Ask(Act::Finish(due), DropRun { stage: Stage::Finishing }),
                Found::Open { observed: false } => Next::Done(Err(Unfinished::Unobserved)),
                Found::Open { observed: true } | Found::Over =>
                    Next::Ask(Act::Check { under_restore, due }, DropRun { stage: Stage::Checking }),
            },
            (Stage::Checking, Told::Checked(seal)) => Next::Ask(Act::Seal(seal), DropRun { stage: Stage::Sealing }),
            (Stage::Finishing, Told::Finished(outcome)) => Next::Done(Ok(outcome)),
            (Stage::Sealing, Told::Sealed(outcome)) => Next::Done(Ok(outcome)),
            _ => Next::Done(Err(Unfinished::Unsettled)),
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<B, D, C, O, F> Plan<Act<B, D, C, F>, Told<B, D, C, O, F>, Result<O, Unfinished<F>>> for DropRun {
    fn step(self, answer: Told<B, D, C, O, F>) -> Turn<B, D, C, O, F> {
        self.on(answer)
    }
}
