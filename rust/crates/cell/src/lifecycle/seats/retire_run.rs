//! The last step of a Move at its source, without its I/O: the source's copies go, and then the Move is taken off the head.
//!
//! The head keeps dues and reads waiting while it selects the Move. So it is released only once nothing of the database is
//! left in the source's queue. A release without an answer is read for, since it or another finisher's can have landed.
//! `verification/verus/retire_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan, contract::Law};
#[cfg(all(verus_keep_ghost, cell_model))]
use {rtdb_effects::plan::contract::{fewer, leads}, vstd::prelude::*};

use crate::lifecycle::succession::MoveStep;

/// One act of the last step. `H` is the head that selects the Move, and `N` is that head with the standing that replaces the
/// selection.
pub enum Act<H, N> {
    /// Read whether the destination's head selects the Move.
    Read,
    /// Remove what the source's queue holds of the database, and check that the head still selects the Move after that.
    Clear(H),
    /// Take the Move off the head.
    Release(N),
    /// Read whether the head still selects the Move.
    Look,
}

/// What came of an act. `F` says why one failed.
pub enum Told<H, N, F> {
    /// The head selects no Move.
    Unselected,
    Selected { step: MoveStep, head: H },
    Cleared(N),
    Released,
    Seen { gone: bool },
    /// The release was refused or never sent. It did nothing and never will.
    NotDone(F),
    /// The act failed. Nothing says that it did not land.
    Failed(F),
}

pub enum Unfinished<F> {
    /// The destination has not adopted the head yet.
    Early,
    /// The answer belongs to another act.
    Unsettled,
    /// This run's release did nothing, and the read after it did not show the Move off the head.
    NotDone(F),
    /// Nothing says whether the last act landed.
    Failed(F),
}

pub enum Stage<F> {
    Reading,
    Clearing,
    Releasing,
    /// This release did not answer as done, and the head is asked whether the Move is off it.
    Looking(Unfinished<F>),
}

/// The last step of a Move, waiting for the answer to one act.
pub struct RetireRun<F> {
    pub stage: Stage<F>,
}

pub type Turn<H, N, F> = Next<Act<H, N>, RetireRun<F>, Result<(), Unfinished<F>>>;

#[cfg(all(verus_keep_ghost, cell_model))]
verus! {

// The facts about the database at hand. They have no definition, so whatever is proved holds for every history.

/// The destination adopted the Move, and `head` is the head that selects it.
pub uninterp spec fn adopted<H>(head: H) -> bool;
/// Nothing is left of what the source's queue held of the database at the check, and the head still selected the Move after
/// that. A due that a slower caller writes there later is handed to the pool that holds the head.
pub uninterp spec fn cleared<N>(next: N) -> bool;
/// No head selects the Move any more.
pub uninterp spec fn taken_off() -> bool;
/// No release of this run can still land.
pub uninterp spec fn settled() -> bool;

/// A run says "not done" only when nothing of it can still land.
pub open spec fn owed<F>(why: Unfinished<F>) -> bool { why is NotDone ==> settled() }

pub open spec fn answered<H, N, F>(act: Act<H, N>, told: Told<H, N, F>) -> bool {
    match (act, told) {
        (_, Told::Failed(_)) => true,
        (Act::Read, Told::Unselected) => taken_off(),
        (Act::Read, Told::Selected { step, head }) => step is Adopted ==> adopted(head),
        (Act::Clear(_), Told::Cleared(next)) => cleared(next),
        (Act::Release(_), Told::Released) => taken_off(),
        (Act::Release(_), Told::NotDone(_)) => settled(),
        (Act::Look, Told::Seen { gone }) => gone ==> taken_off(),
        _ => false,
    }
}

/// The run ends, and the source is not marked.
pub open spec fn stops<H, N, F>(out: Turn<H, N, F>) -> bool { out matches Next::Done(Err(_)) }

pub open spec fn done<H, N, F>() -> Turn<H, N, F> { Next::Done(Ok(())) }

impl<F> RetireRun<F> {
    /// The run waits for the answer to `act`, and what `act` stands on is known.
    pub open spec fn asks<H, N>(self, act: Act<H, N>) -> bool {
        match (self.stage, act) {
            (Stage::Reading, Act::Read) => true,
            (Stage::Clearing, Act::Clear(head)) => adopted(head),
            (Stage::Releasing, Act::Release(next)) => cleared(next),
            (Stage::Looking(why), Act::Look) => owed(why),
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (0, match self.stage {
            Stage::Reading => 3,
            Stage::Clearing => 2,
            Stage::Releasing => 1,
            Stage::Looking(_) => 0,
        })
    }
}

impl<H, N, F> Law<Act<H, N>, Told<H, N, F>, Result<(), Unfinished<F>>> for RetireRun<F> {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Act<H, N>) -> bool { self.asks(request) }

    open spec fn answers(request: Act<H, N>, answer: Told<H, N, F>) -> bool { answered(request, answer) }

    /// The desk marks the source only once no head selects the Move.
    open spec fn meets(goal: (), end: Result<(), Unfinished<F>>) -> bool {
        match end {
            Ok(()) => taken_off(),
            Err(why) => owed(why),
        }
    }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

#[cfg_attr(all(verus_keep_ghost, cell_model), verus_spec(out =>
    ensures
        leads::<Act<H, N>, Told<H, N, F>, Result<(), Unfinished<F>>, RetireRun<F>>(out, ()),
        out == Next::<Act<H, N>, RetireRun<F>, Result<(), Unfinished<F>>>::Ask(Act::Read, RetireRun { stage: Stage::Reading }),
))]
pub fn begin<H, N, F>() -> Turn<H, N, F> {
    Next::Ask(Act::Read, RetireRun { stage: Stage::Reading })
}

#[cfg_attr(all(verus_keep_ghost, cell_model), verus_verify)]
impl<F> RetireRun<F> {
    /// The next act after `told`, or the end.
    #[cfg_attr(all(verus_keep_ghost, cell_model), verus_spec(out =>
        ensures
            forall|act: Act<H, N>| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<Act<H, N>, Told<H, N, F>, Result<(), Unfinished<F>>, RetireRun<F>>(out, ()),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            match (self.stage, told) {
                (Stage::Reading, Told::Unselected) => out == done::<H, N, F>(),
                (Stage::Reading, Told::Selected { step, head }) => match step {
                    MoveStep::Adopted => out == Next::<Act<H, N>, RetireRun<F>, Result<(), Unfinished<F>>>::Ask(
                        Act::Clear(head), RetireRun { stage: Stage::Clearing }),
                    MoveStep::Fenced => stops(out),
                },
                (Stage::Clearing, Told::Cleared(next)) => out == Next::<Act<H, N>, RetireRun<F>, Result<(), Unfinished<F>>>::Ask(
                    Act::Release(next), RetireRun { stage: Stage::Releasing }),
                (Stage::Releasing, Told::Released) => out == done::<H, N, F>(),
                (Stage::Releasing, Told::Failed(why)) => out == Next::<Act<H, N>, RetireRun<F>, Result<(), Unfinished<F>>>::Ask(
                    Act::Look, RetireRun { stage: Stage::Looking(Unfinished::Failed(why)) }),
                (Stage::Releasing, Told::NotDone(why)) => out == Next::<Act<H, N>, RetireRun<F>, Result<(), Unfinished<F>>>::Ask(
                    Act::Look, RetireRun { stage: Stage::Looking(Unfinished::NotDone(why)) }),
                (Stage::Looking(why), Told::Seen { gone }) => if gone {
                    out == done::<H, N, F>()
                } else {
                    out == Next::<Act<H, N>, RetireRun<F>, Result<(), Unfinished<F>>>::Done(Err(why))
                },
                (_, Told::Failed(_) | Told::NotDone(_)) => stops(out),
                _ => true,
            },
    ))]
    pub fn on<H, N>(self, told: Told<H, N, F>) -> Turn<H, N, F> {
        match (self.stage, told) {
            // Only a finisher takes an adopted Move off the head. A retry already passed the cleanup.
            (Stage::Reading, Told::Unselected) => Next::Done(Ok(())),
            (Stage::Reading, Told::Selected { step, head }) => match step {
                MoveStep::Adopted => Next::Ask(Act::Clear(head), RetireRun { stage: Stage::Clearing }),
                MoveStep::Fenced => Next::Done(Err(Unfinished::Early)),
            },
            (Stage::Clearing, Told::Cleared(next)) => Next::Ask(Act::Release(next), RetireRun { stage: Stage::Releasing }),
            (Stage::Releasing, Told::Released) => Next::Done(Ok(())),
            (Stage::Releasing, Told::Failed(why)) =>
                Next::Ask(Act::Look, RetireRun { stage: Stage::Looking(Unfinished::Failed(why)) }),
            // The one that was in the way can be another finisher's release.
            (Stage::Releasing, Told::NotDone(why)) =>
                Next::Ask(Act::Look, RetireRun { stage: Stage::Looking(Unfinished::NotDone(why)) }),
            (Stage::Looking(_), Told::Seen { gone: true }) => Next::Done(Ok(())),
            (Stage::Looking(why), _) => Next::Done(Err(why)),
            (_, Told::Failed(why)) => Next::Done(Err(Unfinished::Failed(why))),
            (_, _) => Next::Done(Err(Unfinished::Unsettled)),
        }
    }
}

#[cfg(not(verus_keep_ghost))]
impl<H, N, F> Law<Act<H, N>, Told<H, N, F>, Result<(), Unfinished<F>>> for RetireRun<F> {}

#[cfg(all(verus_keep_ghost, not(cell_model)))]
#[verifier::external]
mod external_law {
    use super::{Act, Law, RetireRun, Told, Unfinished};
    use vstd::prelude::*;
    verus! {
        #[verifier::external]
        impl<H, N, F> Law<Act<H, N>, Told<H, N, F>, Result<(), Unfinished<F>>> for RetireRun<F> {
            type Goal = ();
            open spec fn goal(&self) -> () { () }
            open spec fn awaits(&self, _request: Act<H, N>) -> bool { false }
            open spec fn answers(_request: Act<H, N>, _answer: Told<H, N, F>) -> bool { false }
            open spec fn meets(_goal: (), _end: Result<(), Unfinished<F>>) -> bool { false }
            open spec fn left(&self) -> (nat, nat) { (0, 0) }
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, cell_model), verus_verify)]
impl<H, N, F> Plan<Act<H, N>, Told<H, N, F>, Result<(), Unfinished<F>>> for RetireRun<F> {
    fn step(self, answer: Told<H, N, F>) -> Turn<H, N, F> {
        self.on(answer)
    }
}
