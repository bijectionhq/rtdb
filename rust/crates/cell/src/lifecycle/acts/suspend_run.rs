//! The acts of a Suspend, without their I/O.
//!
//! A database that no writer has opened yet is seated once, because its suspension keeps the seal of a frame and it has none.
//! Then the head is parked under the suspension, and read again. Only that read says which fence stands, so only it lets the
//! caller be told. A park that failed can still have landed: the caller hears the failure, and a repeat of its order finds
//! the suspension. Nothing serves the writer that was seated for this act, so a run that fails gives it up first.
//! `verification/verus/suspend_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan, contract::Law};
#[cfg(all(verus_keep_ghost, cell_model))]
use {rtdb_effects::plan::contract::{fewer, leads}, vstd::prelude::*};

/// One act of a Suspend.
#[derive(Clone, Copy)]
pub enum Act {
    /// Seat the database once if no writer has opened it yet. `at` is the version of the head that was read.
    Sign { at: u64 },
    /// Park the head of version `over` under the suspension.
    Park { over: u64 },
    /// Read the suspension that stands.
    Read,
    /// Park the writer that [`Self::Sign`] seated. It is released even if that fails.
    GiveUp,
}

/// What came of an act. `C` is the fence of a suspension, and `F` says why an act failed.
pub enum Told<C, F> {
    /// The head is of `version`. It is the one that was read exactly where nobody was seated.
    Signed { version: u64 },
    Parked,
    /// The fence, if the suspension that stands is the one of this order.
    Seen(Option<C>),
    GivenUp,
    /// The act failed. Nothing says that it did not land, and an [`Act::Sign`] that failed left no writer seated.
    Failed(F),
}

pub enum Unfinished<F> {
    /// The park was answered, and the head shows another standing.
    Unconfirmed,
    /// The answer belongs to another act.
    Unsettled,
    Failed(F),
}

/// `seated`: this act seated a writer.
pub enum Stage<F> {
    Signing { at: u64 },
    Parking { seated: bool },
    Reading { seated: bool },
    GivingUp { why: Unfinished<F> },
}

/// A Suspend that waits for the answer to one act.
pub struct SuspendRun<F> {
    pub stage: Stage<F>,
}

pub type Turn<C, F> = Next<Act, SuspendRun<F>, Result<C, Unfinished<F>>>;

#[cfg(all(verus_keep_ghost, cell_model))]
verus! {

// The facts about the database. They have no definition, so whatever is proved holds for every history.

/// The head stands under the suspension of this order, with this fence.
pub uninterp spec fn suspended<C>(fence: C) -> bool;
/// This act holds no writer of the database.
pub uninterp spec fn let_go() -> bool;

pub open spec fn answered<C, F>(act: Act, told: Told<C, F>) -> bool {
    match (act, told) {
        (Act::Sign { at }, Told::Signed { version }) => version == at ==> let_go(),
        (Act::Sign { .. }, Told::Failed(_)) => let_go(),
        (Act::Park { .. }, Told::Parked | Told::Failed(_)) => true,
        (Act::Read, Told::Seen(Some(fence))) => suspended(fence),
        (Act::Read, Told::Seen(None) | Told::Failed(_)) => true,
        (Act::GiveUp, Told::GivenUp) => let_go(),
        _ => false,
    }
}

pub open spec fn next<C, F>(act: Act, stage: Stage<F>) -> Turn<C, F> { Next::Ask(act, SuspendRun { stage }) }

/// The run ends with `why`, and gives up the writer before that if it seated one.
pub open spec fn gives_up<C, F>(seated: bool, why: Unfinished<F>) -> Turn<C, F> {
    if seated { next(Act::GiveUp, Stage::GivingUp { why }) } else { Next::Done(Err(why)) }
}

impl<F> SuspendRun<F> {
    /// The run waits for the answer to `act`. A stage without a seated writer knows that this act holds none.
    pub open spec fn asks(self, act: Act) -> bool {
        match (self.stage, act) {
            (Stage::Signing { at: read }, Act::Sign { at }) => at == read,
            (Stage::Parking { seated }, Act::Park { .. }) => seated || let_go(),
            (Stage::Reading { seated }, Act::Read) => seated || let_go(),
            (Stage::GivingUp { .. }, Act::GiveUp) => true,
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (0, match self.stage {
            Stage::Signing { .. } => 3,
            Stage::Parking { .. } => 2,
            Stage::Reading { .. } => 1,
            Stage::GivingUp { .. } => 0,
        })
    }
}

impl<C, F> Law<Act, Told<C, F>, Result<C, Unfinished<F>>> for SuspendRun<F> {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Act) -> bool { self.asks(request) }

    open spec fn answers(request: Act, answer: Told<C, F>) -> bool { answered(request, answer) }

    /// The caller is told a fence only if the head stands under it. A run that fails holds no writer.
    open spec fn meets(goal: (), end: Result<C, Unfinished<F>>) -> bool {
        match end {
            Ok(fence) => suspended(fence),
            Err(_) => let_go(),
        }
    }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

/// Suspends the database whose head of version `at` was read.
#[cfg_attr(all(verus_keep_ghost, cell_model), verus_spec(out =>
    ensures
        leads::<Act, Told<C, F>, Result<C, Unfinished<F>>, SuspendRun<F>>(out, ()),
        out == next::<C, F>(Act::Sign { at }, Stage::Signing { at }),
))]
pub fn begin<C, F>(at: u64) -> Turn<C, F> {
    Next::Ask(Act::Sign { at }, SuspendRun { stage: Stage::Signing { at } })
}

/// Ends the run with `why`, after the writer that it seated is given up.
#[cfg_attr(all(verus_keep_ghost, cell_model), verus_spec(out => ensures out == gives_up::<C, F>(seated, why)))]
fn give_up<C, F>(seated: bool, why: Unfinished<F>) -> Turn<C, F> {
    if seated {
        Next::Ask(Act::GiveUp, SuspendRun { stage: Stage::GivingUp { why } })
    } else {
        Next::Done(Err(why))
    }
}

#[cfg_attr(all(verus_keep_ghost, cell_model), verus_verify)]
impl<F> SuspendRun<F> {
    /// The next act after `told`, or the end.
    #[cfg_attr(all(verus_keep_ghost, cell_model), verus_spec(out =>
        ensures
            forall|act: Act| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<Act, Told<C, F>, Result<C, Unfinished<F>>, SuspendRun<F>>(out, ()),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            match (self.stage, told) {
                // The caller hears the first failure, whatever became of the writer.
                (Stage::GivingUp { why }, _) => out == Next::<Act, SuspendRun<F>, Result<C, Unfinished<F>>>::Done(Err(why)),
                (Stage::Signing { at }, Told::Signed { version }) =>
                    out == next::<C, F>(Act::Park { over: version }, Stage::Parking { seated: version != at }),
                (Stage::Signing { .. }, Told::Failed(why)) => out == gives_up::<C, F>(false, Unfinished::Failed(why)),
                (Stage::Parking { seated }, Told::Parked) => out == next::<C, F>(Act::Read, Stage::Reading { seated }),
                (Stage::Parking { seated }, Told::Failed(why)) => out == gives_up::<C, F>(seated, Unfinished::Failed(why)),
                (Stage::Reading { .. }, Told::Seen(Some(fence))) =>
                    out == Next::<Act, SuspendRun<F>, Result<C, Unfinished<F>>>::Done(Ok(fence)),
                (Stage::Reading { seated }, Told::Seen(None)) => out == gives_up::<C, F>(seated, Unfinished::Unconfirmed),
                (Stage::Reading { seated }, Told::Failed(why)) => out == gives_up::<C, F>(seated, Unfinished::Failed(why)),
                (Stage::Signing { .. }, _) => out == gives_up::<C, F>(false, Unfinished::Unsettled),
                (Stage::Parking { seated }, _) => out == gives_up::<C, F>(seated, Unfinished::Unsettled),
                (Stage::Reading { seated }, _) => out == gives_up::<C, F>(seated, Unfinished::Unsettled),
            },
    ))]
    pub fn on<C>(self, told: Told<C, F>) -> Turn<C, F> {
        match (self.stage, told) {
            (Stage::GivingUp { why }, _) => Next::Done(Err(why)),
            (Stage::Signing { at }, Told::Signed { version }) =>
                Next::Ask(Act::Park { over: version }, SuspendRun { stage: Stage::Parking { seated: version != at } }),
            (Stage::Signing { .. }, Told::Failed(why)) => give_up(false, Unfinished::Failed(why)),
            (Stage::Parking { seated }, Told::Parked) => Next::Ask(Act::Read, SuspendRun { stage: Stage::Reading { seated } }),
            (Stage::Parking { seated }, Told::Failed(why)) => give_up(seated, Unfinished::Failed(why)),
            (Stage::Reading { .. }, Told::Seen(Some(fence))) => Next::Done(Ok(fence)),
            (Stage::Reading { seated }, Told::Seen(None)) => give_up(seated, Unfinished::Unconfirmed),
            (Stage::Reading { seated }, Told::Failed(why)) => give_up(seated, Unfinished::Failed(why)),
            (Stage::Signing { .. }, _) => give_up(false, Unfinished::Unsettled),
            (Stage::Parking { seated }, _) => give_up(seated, Unfinished::Unsettled),
            (Stage::Reading { seated }, _) => give_up(seated, Unfinished::Unsettled),
        }
    }
}

#[cfg(not(verus_keep_ghost))]
impl<C, F> Law<Act, Told<C, F>, Result<C, Unfinished<F>>> for SuspendRun<F> {}

#[cfg(all(verus_keep_ghost, not(cell_model)))]
#[verifier::external]
mod external_law {
    use super::{Act, Law, SuspendRun, Told, Unfinished};
    use vstd::prelude::*;
    verus! {
        #[verifier::external]
        impl<C, F> Law<Act, Told<C, F>, Result<C, Unfinished<F>>> for SuspendRun<F> {
            type Goal = ();
            open spec fn goal(&self) -> () { () }
            open spec fn awaits(&self, _request: Act) -> bool { false }
            open spec fn answers(_request: Act, _answer: Told<C, F>) -> bool { false }
            open spec fn meets(_goal: (), _end: Result<C, Unfinished<F>>) -> bool { false }
            open spec fn left(&self) -> (nat, nat) { (0, 0) }
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, cell_model), verus_verify)]
impl<C, F> Plan<Act, Told<C, F>, Result<C, Unfinished<F>>> for SuspendRun<F> {
    fn step(self, answer: Told<C, F>) -> Turn<C, F> {
        self.on(answer)
    }
}
