//! An attempt to bear a database under its turn, without its I/O: a create, a fork in one step, a genesis database or the
//! successor of a loss.
//!
//! The attempt can stop anywhere, so its timer stands before anything else. The birth record takes the id before anything is in
//! storage, and it is written only for an id that storage does not have already. A name leads to the database only after its
//! birth, and the caller hears "born" only after that. The timer is cleared last, and only by an attempt that published its
//! birth: a successor waits for the end of its loss under it. `verification/verus/create_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan, contract::Law};
#[cfg(all(verus_keep_ghost, cell_model))]
use {rtdb_effects::plan::contract::{fewer, leads}, vstd::prelude::*};

/// What an attempt has to do.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
pub struct Order {
    /// Nothing was tried under this id before, so storage may have nothing of it.
    pub fresh: bool,
    /// The attempt writes the birth record. The record of a genesis database stands before it.
    pub records: bool,
    /// The birth takes a name. The successor of a loss gets its name later, from the end of the loss.
    pub names: bool,
}

pub enum Act {
    Arm,
    /// Refuse an id that storage has already.
    Check,
    Record,
    /// Write the birth and its head.
    Bear,
    /// Bind the name and publish the birth.
    Publish,
}

/// What came of an act. `T` is the timer of this attempt, `B` the birth, and `F` says why an act failed.
pub enum Told<T, B, F> {
    Armed(T),
    Unused,
    Recorded,
    Born(B),
    Published,
    /// The act failed. Nothing says that it did not land.
    Failed(F),
}

/// A birth. `cleared` says that no timer has to find it any more.
pub struct Borne<T, B> {
    pub timer: T,
    pub birth: B,
    pub cleared: bool,
}

pub enum Unborn<F> {
    Failed(F),
    /// The answer belongs to another act.
    Odd,
}

pub enum Stage<T, B> {
    Arming,
    Checking(T),
    Recording(T),
    Bearing(T),
    Publishing(T, B),
}

/// An attempt that waits for the answer to one act.
pub struct CreateRun<T, B> {
    pub order: Order,
    pub stage: Stage<T, B>,
}

pub type End<T, B, F> = Result<Borne<T, B>, Unborn<F>>;
pub type Turn<T, B, F> = Next<Act, CreateRun<T, B>, End<T, B, F>>;

#[cfg(all(verus_keep_ghost, cell_model))]
verus! {

// The facts about the attempt at hand. They have no definition, so whatever is proved holds for every history.

/// This timer finds whatever the attempt leaves behind.
pub uninterp spec fn timed<T>(timer: T) -> bool;
/// Storage had nothing under the id.
pub uninterp spec fn unused() -> bool;
/// The birth record of this very birth has the id.
pub uninterp spec fn recorded() -> bool;
/// The database has its head, and this is its birth.
pub uninterp spec fn born<B>(birth: B) -> bool;
/// The name leads to the database, and no timer ends it any more.
pub uninterp spec fn published() -> bool;

pub open spec fn answered<T, B, F>(act: Act, told: Told<T, B, F>) -> bool {
    match (act, told) {
        (_, Told::Failed(_)) => true,
        (Act::Arm, Told::Armed(timer)) => timed(timer),
        (Act::Check, Told::Unused) => unused(),
        (Act::Record, Told::Recorded) => recorded(),
        (Act::Bear, Told::Born(birth)) => born(birth),
        (Act::Publish, Told::Published) => published(),
        _ => false,
    }
}

pub open spec fn ask<T, B, F>(act: Act, order: Order, stage: Stage<T, B>) -> Turn<T, B, F> {
    Next::Ask(act, CreateRun { order, stage })
}

pub open spec fn ends<T, B, F>(end: End<T, B, F>) -> Turn<T, B, F> { Next::Done(end) }

/// The act that follows once the id is known to be free for `order`.
pub open spec fn takes<T, B, F>(order: Order, timer: T) -> Turn<T, B, F> {
    if order.records { ask(Act::Record, order, Stage::Recording(timer)) } else { ask(Act::Bear, order, Stage::Bearing(timer)) }
}

impl<T, B> CreateRun<T, B> {
    /// The run waits for the answer to `act`, and what `act` stands on is known.
    pub open spec fn asks(self, act: Act) -> bool {
        let free = self.order.fresh ==> unused();
        match (self.stage, act) {
            (Stage::Arming, Act::Arm) => true,
            (Stage::Checking(timer), Act::Check) => timed(timer),
            (Stage::Recording(timer), Act::Record) => timed(timer) && free,
            (Stage::Bearing(timer), Act::Bear) => timed(timer) && free && (self.order.records ==> recorded()),
            (Stage::Publishing(timer, birth), Act::Publish) => timed(timer) && born(birth),
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (0, match self.stage {
            Stage::Arming => 4,
            Stage::Checking(_) => 3,
            Stage::Recording(_) => 2,
            Stage::Bearing(_) => 1,
            Stage::Publishing(_, _) => 0,
        })
    }
}

impl<T, B, F> Law<Act, Told<T, B, F>, End<T, B, F>> for CreateRun<T, B> {
    type Goal = Order;

    open spec fn goal(&self) -> Order { self.order }

    open spec fn awaits(&self, request: Act) -> bool { self.asks(request) }

    open spec fn answers(request: Act, answer: Told<T, B, F>) -> bool { answered(request, answer) }

    /// A birth that takes a name is told only as published, and only then is its timer done.
    open spec fn meets(goal: Order, end: End<T, B, F>) -> bool {
        end matches Ok(borne) ==> born(borne.birth) && timed(borne.timer)
            && (goal.names ==> published()) && (borne.cleared ==> published())
    }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

#[cfg_attr(all(verus_keep_ghost, cell_model), verus_spec(out =>
    ensures
        leads::<Act, Told<T, B, F>, End<T, B, F>, CreateRun<T, B>>(out, order),
        out == ask::<T, B, F>(Act::Arm, order, Stage::Arming),
))]
pub fn begin<T, B, F>(order: Order) -> Turn<T, B, F> {
    Next::Ask(Act::Arm, CreateRun { order, stage: Stage::Arming })
}

/// Takes the id: with the birth record, or by the birth itself where the record stands.
#[cfg_attr(all(verus_keep_ghost, cell_model), verus_spec(out =>
    ensures out == takes::<T, B, F>(order, timer),
))]
fn take<T, B, F>(order: Order, timer: T) -> Turn<T, B, F> {
    if order.records {
        Next::Ask(Act::Record, CreateRun { order, stage: Stage::Recording(timer) })
    } else {
        Next::Ask(Act::Bear, CreateRun { order, stage: Stage::Bearing(timer) })
    }
}

#[cfg_attr(all(verus_keep_ghost, cell_model), verus_verify)]
impl<T, B> CreateRun<T, B> {
    /// The next act after `told`, or the end.
    #[cfg_attr(all(verus_keep_ghost, cell_model), verus_spec(out =>
        ensures
            forall|act: Act| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<Act, Told<T, B, F>, End<T, B, F>, CreateRun<T, B>>(out, self.order),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            match (self.stage, told) {
                (Stage::Arming, Told::Armed(timer)) => if self.order.fresh {
                    out == ask::<T, B, F>(Act::Check, self.order, Stage::Checking(timer))
                } else {
                    out == takes::<T, B, F>(self.order, timer)
                },
                (Stage::Checking(timer), Told::Unused) => out == takes::<T, B, F>(self.order, timer),
                (Stage::Recording(timer), Told::Recorded) =>
                    out == ask::<T, B, F>(Act::Bear, self.order, Stage::Bearing(timer)),
                (Stage::Bearing(timer), Told::Born(birth)) => if self.order.names {
                    out == ask::<T, B, F>(Act::Publish, self.order, Stage::Publishing(timer, birth))
                } else {
                    out == ends::<T, B, F>(Ok(Borne { timer, birth, cleared: false }))
                },
                (Stage::Publishing(timer, birth), Told::Published) =>
                    out == ends::<T, B, F>(Ok(Borne { timer, birth, cleared: true })),
                (_, Told::Failed(why)) => out == ends::<T, B, F>(Err(Unborn::Failed(why))),
                _ => out == ends::<T, B, F>(Err(Unborn::Odd)),
            },
    ))]
    pub fn on<F>(self, told: Told<T, B, F>) -> Turn<T, B, F> {
        let order = self.order;
        match (self.stage, told) {
            (Stage::Arming, Told::Armed(timer)) => {
                if order.fresh {
                    Next::Ask(Act::Check, CreateRun { order, stage: Stage::Checking(timer) })
                } else {
                    take(order, timer)
                }
            }
            (Stage::Checking(timer), Told::Unused) => take(order, timer),
            (Stage::Recording(timer), Told::Recorded) =>
                Next::Ask(Act::Bear, CreateRun { order, stage: Stage::Bearing(timer) }),
            (Stage::Bearing(timer), Told::Born(birth)) => {
                if order.names {
                    Next::Ask(Act::Publish, CreateRun { order, stage: Stage::Publishing(timer, birth) })
                } else {
                    Next::Done(Ok(Borne { timer, birth, cleared: false }))
                }
            }
            (Stage::Publishing(timer, birth), Told::Published) => Next::Done(Ok(Borne { timer, birth, cleared: true })),
            (_, Told::Failed(why)) => Next::Done(Err(Unborn::Failed(why))),
            (_, _) => Next::Done(Err(Unborn::Odd)),
        }
    }
}

#[cfg(not(verus_keep_ghost))]
impl<T, B, F> Law<Act, Told<T, B, F>, End<T, B, F>> for CreateRun<T, B> {}

#[cfg(all(verus_keep_ghost, not(cell_model)))]
#[verifier::external]
mod external_law {
    use super::{Act, CreateRun, End, Law, Told};
    use vstd::prelude::*;
    verus! {
        #[verifier::external]
        impl<T, B, F> Law<Act, Told<T, B, F>, End<T, B, F>> for CreateRun<T, B> {
            type Goal = ();
            open spec fn goal(&self) -> () { () }
            open spec fn awaits(&self, _request: Act) -> bool { false }
            open spec fn answers(_request: Act, _answer: Told<T, B, F>) -> bool { false }
            open spec fn meets(_goal: (), _end: End<T, B, F>) -> bool { false }
            open spec fn left(&self) -> (nat, nat) { (0, 0) }
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, cell_model), verus_verify)]
impl<T, B, F> Plan<Act, Told<T, B, F>, End<T, B, F>> for CreateRun<T, B> {
    fn step(self, answer: Told<T, B, F>) -> Turn<T, B, F> {
        self.on(answer)
    }
}
