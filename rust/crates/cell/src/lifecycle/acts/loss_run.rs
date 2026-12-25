//! The acts of a declared loss on the node of the lost database, without their I/O.
//!
//! The control process recorded one successor and one version of the lost head under the operator's retry key. A loss that
//! already ended the database is finished first and answers. Otherwise the call checks the evidence, waits the whole quiet
//! window, bears the successor, and seals over the recorded version alone. After a failure the head is read again: another
//! call under the key can have sealed this very loss, and its answer goes before the failure. Unless it did, the caller
//! hears the failure as it came, which can leave the outcome unknown. `verification/verus/loss_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use {rtdb_effects::plan::contract::{Law, fewer, leads}, vstd::prelude::*};

use crate::lifecycle::succession::{LossCall, LossRecord, LostHead, loss_call};

/// One act of a declared loss. `C` is what the check read for the birth and the seal, and `S` is the born successor.
pub enum Act<C, S> {
    /// Complete the loss that ended the head at `version` and the log position `end` in favour of `named`, whoever declared it.
    Finish { version: u64, end: u64, named: u128 },
    /// Check the evidence against the head of version `over`, and read what the birth and the seal need.
    Check { over: u64 },
    /// Wait the quiet window. Nothing durable proves an earlier wait.
    Wait,
    /// Bear the successor `named`, whose record says that its seal replaces the version `over`.
    Birth { over: u64, named: u128, checked: C },
    /// Seal the loss to `named` over the version `over`, and pass the name on.
    Seal { over: u64, named: u128, born: S },
    /// Read the head after a failure.
    Read,
    /// End the successor if no seal to it can land any more. Otherwise its timer does that later.
    GiveUp,
}

/// What a read of the lost head says.
pub enum Found<F> {
    Open { version: u64 },
    /// It ended lost to `named` at `version` and the log position `end`.
    Lost { version: u64, end: u64, named: u128 },
    /// It ended in another way, and this is what the caller hears of it.
    Ended(F),
}

/// What came of an act. `O` is what the caller is told of a sealed loss, and `F` says why an act failed.
pub enum Told<C, S, O, F> {
    /// `same_order`: the End selects this declaration's own order.
    Finished { same_order: bool, outcome: O },
    Checked(C),
    Waited,
    Born(S),
    Sealed(O),
    Stands(Found<F>),
    GivenUp,
    /// The act failed, and nothing says that it did not land. `unsealed`: the failure says that no loss of this call stands
    /// over the head, so the successor may have nothing left to wait for.
    Failed { why: F, unsealed: bool },
}

pub enum Unfinished<F> {
    /// The head stands at `found`, and the key declares nothing any more.
    Superseded { found: u64 },
    /// The loss is recorded with another successor or statement.
    Decided,
    /// The database ended in another way.
    Over(F),
    /// The answer belongs to another act.
    Unsettled,
    Failed(F),
}

pub enum Stage<C, F> {
    /// `unsealed`: an act of this call failed before, and said that no loss of this call stands.
    Finishing { named: u128, unsealed: bool },
    Checking,
    Waiting { checked: C },
    Birthing,
    Sealing,
    Reading { why: F, unsealed: bool },
    GivingUp { why: Unfinished<F> },
}

/// A declared loss that waits for the answer to one act.
pub struct LossRun<C, F> {
    /// The version of the lost head that the retry key records.
    pub planned: u64,
    /// The one successor that the retry key records.
    pub successor: u128,
    pub stage: Stage<C, F>,
}

pub type Turn<C, S, O, F> = Next<Act<C, S>, LossRun<C, F>, Result<O, Unfinished<F>>>;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

// The facts about the lost database. They have no definition, so whatever is proved holds for every history.

/// The evidence covers the hot segment of the head at `over`, and `checked` was read for its birth and its seal.
pub uninterp spec fn admitted<C>(over: u64, checked: C) -> bool;
/// This call waited the whole quiet window after its check.
pub uninterp spec fn waited() -> bool;
/// The successor `named` is born from the lost database, and its record names the version `over` that its seal replaces.
pub uninterp spec fn is_born<S>(over: u64, named: u128, born: S) -> bool;
/// The End selects the order of this declaration to `named`, its collection is armed, the name has passed on, and `outcome`
/// tells that End.
pub uninterp spec fn selected<O>(named: u128, outcome: O) -> bool;

pub open spec fn answered<C, S, O, F>(act: Act<C, S>, told: Told<C, S, O, F>) -> bool {
    match (act, told) {
        (Act::Finish { named, .. }, Told::Finished { same_order, outcome }) => same_order ==> selected(named, outcome),
        (Act::Check { over }, Told::Checked(checked)) => admitted(over, checked),
        (Act::Wait, Told::Waited) => waited(),
        (Act::Birth { over, named, .. }, Told::Born(born)) => is_born(over, named, born),
        (Act::Seal { named, .. }, Told::Sealed(outcome)) => selected(named, outcome),
        (Act::Read, Told::Stands(_)) => true,
        (Act::GiveUp, _) => true,
        (_, Told::Failed { .. }) => true,
        _ => false,
    }
}

/// What the caller is owed for the recorded successor and version.
pub ghost struct Plea {
    pub planned: u64,
    pub successor: u128,
}

pub open spec fn next<C, S, O, F>(act: Act<C, S>, planned: u64, successor: u128, stage: Stage<C, F>) -> Turn<C, S, O, F> {
    Next::Ask(act, LossRun { planned, successor, stage })
}

/// The caller hears `why`. Before that the successor is ended if the failure said that no loss of this call stands.
pub open spec fn refused<C, S, O, F>(planned: u64, successor: u128, why: Unfinished<F>, unsealed: bool) -> Turn<C, S, O, F> {
    if unsealed { next(Act::GiveUp, planned, successor, Stage::GivingUp { why }) } else { Next::Done(Err(why)) }
}

/// What follows a read of the head that this call made after its act failed with `why`.
pub open spec fn reread<C, S, O, F>(planned: u64, successor: u128, found: Found<F>, why: F, unsealed: bool) -> Turn<C, S, O, F> {
    match found {
        Found::Lost { version, end, named } => next(Act::Finish { version, end, named }, planned, successor, Stage::Finishing { named, unsealed }),
        Found::Ended(over) => refused(planned, successor, Unfinished::Over(over), unsealed),
        Found::Open { version } => if version == planned {
            refused(planned, successor, Unfinished::Failed(why), unsealed)
        } else {
            refused(planned, successor, Unfinished::Superseded { found: version }, unsealed)
        },
    }
}

impl<C, F> LossRun<C, F> {
    /// The run waits for the answer to `act`, and what `act` stands on is known.
    pub open spec fn asks<S>(self, act: Act<C, S>) -> bool {
        match (self.stage, act) {
            (Stage::Finishing { named: ended, .. }, Act::Finish { named, .. }) => named == ended,
            (Stage::Checking, Act::Check { over }) => over == self.planned,
            (Stage::Waiting { checked }, Act::Wait) => admitted(self.planned, checked),
            (Stage::Birthing, Act::Birth { over, named, checked }) =>
                over == self.planned && named == self.successor && admitted(over, checked) && waited(),
            (Stage::Sealing, Act::Seal { over, named, born }) =>
                over == self.planned && named == self.successor && is_born(over, named, born) && waited(),
            (Stage::Reading { .. }, Act::Read) => true,
            (Stage::GivingUp { why }, Act::GiveUp) => told_true(self.planned, why),
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (0, match self.stage {
            Stage::Checking => 6,
            Stage::Waiting { .. } => 5,
            Stage::Birthing => 4,
            Stage::Sealing => 3,
            Stage::Reading { .. } => 2,
            Stage::Finishing { .. } => 1,
            Stage::GivingUp { .. } => 0,
        })
    }
}

/// A key is called superseded only over a head that left its version.
pub open spec fn told_true<F>(planned: u64, why: Unfinished<F>) -> bool {
    match why {
        Unfinished::Superseded { found } => found != planned,
        _ => true,
    }
}

impl<C, S, O, F> Law<Act<C, S>, Told<C, S, O, F>, Result<O, Unfinished<F>>> for LossRun<C, F> {
    type Goal = Plea;

    open spec fn goal(&self) -> Plea { Plea { planned: self.planned, successor: self.successor } }

    open spec fn awaits(&self, request: Act<C, S>) -> bool { self.asks(request) }

    open spec fn answers(request: Act<C, S>, answer: Told<C, S, O, F>) -> bool { answered(request, answer) }

    /// The caller is told a loss only if the End selects its own order to the recorded successor.
    open spec fn meets(goal: Plea, end: Result<O, Unfinished<F>>) -> bool {
        match end {
            Ok(outcome) => selected(goal.successor, outcome),
            Err(why) => told_true(goal.planned, why),
        }
    }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

/// Declares the loss of the head that `found` describes, to the `successor` and over the version `planned` of the retry key.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        leads::<Act<C, S>, Told<C, S, O, F>, Result<O, Unfinished<F>>, LossRun<C, F>>(out, Plea { planned, successor }),
        match found {
            Found::Lost { version, end, named } =>
                out == next::<C, S, O, F>(Act::Finish { version, end, named }, planned, successor, Stage::Finishing { named, unsealed: false }),
            Found::Ended(over) => out == refused::<C, S, O, F>(planned, successor, Unfinished::Over(over), false),
            Found::Open { version } => if version == planned {
                out == next::<C, S, O, F>(Act::Check { over: planned }, planned, successor, Stage::Checking)
            } else {
                out == refused::<C, S, O, F>(planned, successor, Unfinished::Superseded { found: version }, false)
            },
        },
))]
pub fn begin<C, S, O, F>(planned: u64, successor: u128, found: Found<F>) -> Turn<C, S, O, F> {
    match found {
        Found::Lost { version, end, named } => Next::Ask(
            Act::Finish { version, end, named },
            LossRun { planned, successor, stage: Stage::Finishing { named, unsealed: false } },
        ),
        Found::Ended(over) => Next::Done(Err(Unfinished::Over(over))),
        Found::Open { version } => {
            match loss_call(LossRecord::Planned { successor, version: planned }, LostHead::Open { version }) {
                LossCall::Act => Next::Ask(Act::Check { over: planned }, LossRun { planned, successor, stage: Stage::Checking }),
                LossCall::Superseded => Next::Done(Err(Unfinished::Superseded { found: version })),
                _ => Next::Done(Err(Unfinished::Unsettled)),
            }
        }
    }
}

/// Ends the run with `why`, after the successor is ended where nothing of this call can stand.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures out == refused::<C, S, O, F>(planned, successor, why, unsealed),
))]
fn refuse<C, S, O, F>(planned: u64, successor: u128, why: Unfinished<F>, unsealed: bool) -> Turn<C, S, O, F> {
    if unsealed {
        Next::Ask(Act::GiveUp, LossRun { planned, successor, stage: Stage::GivingUp { why } })
    } else {
        Next::Done(Err(why))
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<C, F> LossRun<C, F> {
    /// The next act after `told`, or the end.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            forall|act: Act<C, S>| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<Act<C, S>, Told<C, S, O, F>, Result<O, Unfinished<F>>, LossRun<C, F>>(
                    out, Plea { planned: self.planned, successor: self.successor }),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            match (self.stage, told) {
                (Stage::GivingUp { why }, _) => out == Next::<Act<C, S>, LossRun<C, F>, Result<O, Unfinished<F>>>::Done(Err(why)),
                (Stage::Finishing { named, unsealed }, Told::Finished { same_order, outcome }) =>
                    if named == self.successor && same_order {
                        out == Next::<Act<C, S>, LossRun<C, F>, Result<O, Unfinished<F>>>::Done(Ok(outcome))
                    } else {
                        out == refused::<C, S, O, F>(self.planned, self.successor, Unfinished::Decided, unsealed)
                    },
                (Stage::Finishing { unsealed, .. }, Told::Failed { why, .. }) =>
                    out == refused::<C, S, O, F>(self.planned, self.successor, Unfinished::Failed(why), unsealed),
                (Stage::Checking, Told::Checked(checked)) =>
                    out == next::<C, S, O, F>(Act::Wait, self.planned, self.successor, Stage::Waiting { checked }),
                (Stage::Waiting { checked }, Told::Waited) => out == next::<C, S, O, F>(
                    Act::Birth { over: self.planned, named: self.successor, checked }, self.planned, self.successor, Stage::Birthing),
                (Stage::Birthing, Told::Born(born)) => out == next::<C, S, O, F>(
                    Act::Seal { over: self.planned, named: self.successor, born }, self.planned, self.successor, Stage::Sealing),
                (Stage::Sealing, Told::Sealed(outcome)) =>
                    out == Next::<Act<C, S>, LossRun<C, F>, Result<O, Unfinished<F>>>::Done(Ok(outcome)),
                (Stage::Reading { why, unsealed }, Told::Stands(found)) =>
                    out == reread::<C, S, O, F>(self.planned, self.successor, found, why, unsealed),
                // The head did not answer, so nobody knows whether the loss stands, and the successor keeps its timer.
                (Stage::Reading { why, .. }, Told::Failed { .. }) =>
                    out == Next::<Act<C, S>, LossRun<C, F>, Result<O, Unfinished<F>>>::Done(Err(Unfinished::Failed(why))),
                (_, Told::Failed { why, unsealed }) =>
                    out == next::<C, S, O, F>(Act::Read, self.planned, self.successor, Stage::Reading { why, unsealed }),
                _ => out == Next::<Act<C, S>, LossRun<C, F>, Result<O, Unfinished<F>>>::Done(Err(Unfinished::Unsettled)),
            },
    ))]
    pub fn on<S, O>(self, told: Told<C, S, O, F>) -> Turn<C, S, O, F> {
        let LossRun { planned, successor, stage } = self;
        match (stage, told) {
            (Stage::GivingUp { why }, _) => Next::Done(Err(why)),
            (Stage::Finishing { named, unsealed }, Told::Finished { same_order, outcome }) => {
                match loss_call(LossRecord::Planned { successor, version: planned }, LostHead::Lost { successor: named, same_order }) {
                    LossCall::Answer => Next::Done(Ok(outcome)),
                    _ => refuse(planned, successor, Unfinished::Decided, unsealed),
                }
            }
            (Stage::Finishing { unsealed, .. }, Told::Failed { why, .. }) =>
                refuse(planned, successor, Unfinished::Failed(why), unsealed),
            (Stage::Checking, Told::Checked(checked)) =>
                Next::Ask(Act::Wait, LossRun { planned, successor, stage: Stage::Waiting { checked } }),
            (Stage::Waiting { checked }, Told::Waited) => Next::Ask(
                Act::Birth { over: planned, named: successor, checked }, LossRun { planned, successor, stage: Stage::Birthing },
            ),
            (Stage::Birthing, Told::Born(born)) => Next::Ask(
                Act::Seal { over: planned, named: successor, born }, LossRun { planned, successor, stage: Stage::Sealing },
            ),
            (Stage::Sealing, Told::Sealed(outcome)) => Next::Done(Ok(outcome)),
            (Stage::Reading { why, unsealed }, Told::Stands(found)) => match found {
                Found::Lost { version, end, named } => Next::Ask(
                    Act::Finish { version, end, named },
                    LossRun { planned, successor, stage: Stage::Finishing { named, unsealed } },
                ),
                Found::Ended(over) => refuse(planned, successor, Unfinished::Over(over), unsealed),
                Found::Open { version } => {
                    match loss_call(LossRecord::Planned { successor, version: planned }, LostHead::Open { version }) {
                        LossCall::Act => refuse(planned, successor, Unfinished::Failed(why), unsealed),
                        _ => refuse(planned, successor, Unfinished::Superseded { found: version }, unsealed),
                    }
                }
            },
            (Stage::Reading { why, .. }, Told::Failed { .. }) => Next::Done(Err(Unfinished::Failed(why))),
            (_, Told::Failed { why, unsealed }) =>
                Next::Ask(Act::Read, LossRun { planned, successor, stage: Stage::Reading { why, unsealed } }),
            _ => Next::Done(Err(Unfinished::Unsettled)),
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<C, S, O, F> Plan<Act<C, S>, Told<C, S, O, F>, Result<O, Unfinished<F>>> for LossRun<C, F> {
    fn step(self, answer: Told<C, S, O, F>) -> Turn<C, S, O, F> {
        self.on(answer)
    }
}
