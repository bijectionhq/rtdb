//! The publication of a birth, without its I/O. The caller holds the turn of the database, except where it is the successor of
//! a lost one. There it holds the turn of the lost one, and the compare on the head decides between two writers.
//!
//! A database is born with a mark on its head that says that nobody was told of it. After its name or its route is bound, a
//! compare on the head takes the mark away, and only then does the caller hear "born". The timer of the birth ends only a head
//! that still has the mark, at the version that it read. So the head has one winner: the publication, or the End. A publisher
//! that finds the head ended gives the name back and says "not born". `verification/verus/bind_run` mounts this file and
//! proves it over every order of the timer and two publishers.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan, contract::Law};
#[cfg(all(verus_keep_ghost, cell_model))]
use {rtdb_effects::plan::contract::{fewer, leads}, vstd::prelude::*};

/// How often a publisher reads the head again after another writer moved it.
pub const READS_AGAIN: u8 = 7;

/// One act of a publication. `S` is a head that has the mark, as it was read, and `L` one that has no database to publish.
pub enum Act<S, L> {
    /// Bind the name or the route.
    Bind,
    Look,
    /// Take the mark away, if the head is still the one that was read.
    Publish(S),
    /// Take the name off the database that ended.
    GiveBack(L),
}

/// What the head says after the name was bound.
pub enum Found<S, L> {
    /// The mark is gone, so no timer ends the database.
    Published,
    Unpublished(S),
    /// The database ended, or was never born.
    Over(L),
}

/// What came of an act. `F` says why it failed.
pub enum Told<S, L, F> {
    Bound,
    Found(Found<S, L>),
    Published,
    /// Another write came first, and the mark was not touched.
    Moved,
    GivenBack,
    /// The act failed, and nothing says that it did not land.
    Failed(F),
}

/// Why the caller does not hear "born".
pub enum Unborn<F> {
    /// The database ended first, and the name is off it.
    Over,
    /// Other writers moved the head each time.
    Moving,
    /// The answer belongs to another act.
    Unsettled,
    Failed(F),
}

#[derive(Clone, Copy)]
pub enum Stage {
    Binding,
    Looking,
    Publishing,
    GivingBack,
}

/// A publication that waits for the answer to one act. `again` counts the reads that are left after this one.
pub struct BindRun {
    pub stage: Stage,
    pub again: u8,
}

pub type Turn<S, L, F> = Next<Act<S, L>, BindRun, Result<(), Unborn<F>>>;

#[cfg(all(verus_keep_ghost, cell_model))]
verus! {

// The facts about the database. They have no definition, so whatever is proved holds for every history.

/// The name or the route leads to the database.
pub uninterp spec fn bound() -> bool;
/// The head has no mark, or a selected Move holds it that takes the mark along. No timer ends such a database.
pub uninterp spec fn published() -> bool;
/// `head` was read after the name was bound, and it had the mark.
pub uninterp spec fn marked<S>(head: S) -> bool;
/// `head` has no database to publish.
pub uninterp spec fn over<L>(head: L) -> bool;
/// The name does not lead to the database that ended, unless its end keeps it.
pub uninterp spec fn given_back() -> bool;

pub open spec fn answered<S, L, F>(act: Act<S, L>, told: Told<S, L, F>) -> bool {
    match (act, told) {
        (_, Told::Failed(_)) => true,
        (Act::Bind, Told::Bound) => bound(),
        (Act::Look, Told::Found(Found::Published)) => published(),
        (Act::Look, Told::Found(Found::Unpublished(head))) => marked(head),
        (Act::Look, Told::Found(Found::Over(head))) => over(head),
        (Act::Publish(_), Told::Published) => published(),
        (Act::Publish(_), Told::Moved) => true,
        (Act::GiveBack(_), Told::GivenBack) => given_back(),
        _ => false,
    }
}

pub open spec fn next<S, L, F>(act: Act<S, L>, stage: Stage, again: u8) -> Turn<S, L, F> {
    Next::Ask(act, BindRun { stage, again })
}

pub open spec fn ends<S, L, F>(end: Result<(), Unborn<F>>) -> Turn<S, L, F> { Next::Done(end) }

impl BindRun {
    /// The run waits for the answer to `act`, and what `act` stands on is known.
    pub open spec fn asks<S, L>(self, act: Act<S, L>) -> bool {
        match (self.stage, act) {
            (Stage::Binding, Act::Bind) => true,
            (Stage::Looking, Act::Look) => bound(),
            (Stage::Publishing, Act::Publish(head)) => bound() && marked(head),
            (Stage::GivingBack, Act::GiveBack(head)) => over(head),
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        match self.stage {
            Stage::Binding => (self.again as nat + 1, 0),
            Stage::Looking => (self.again as nat, 2),
            Stage::Publishing => (self.again as nat, 1),
            Stage::GivingBack => (0, 0),
        }
    }
}

impl<S, L, F> Law<Act<S, L>, Told<S, L, F>, Result<(), Unborn<F>>> for BindRun {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Act<S, L>) -> bool { self.asks(request) }

    open spec fn answers(request: Act<S, L>, answer: Told<S, L, F>) -> bool { answered(request, answer) }

    /// "Born" is told only of a published database, and "not born" only after the name was given back.
    open spec fn meets(goal: (), end: Result<(), Unborn<F>>) -> bool {
        match end {
            Ok(()) => published(),
            Err(Unborn::Over) => given_back(),
            Err(_) => true,
        }
    }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

/// Publishes the born database. `named` says that its name leads to it already.
#[cfg_attr(all(verus_keep_ghost, cell_model), verus_spec(out =>
    ensures
        (named ==> bound()) ==> leads::<Act<S, L>, Told<S, L, F>, Result<(), Unborn<F>>, BindRun>(out, ()),
        out == if named { next::<S, L, F>(Act::Look, Stage::Looking, READS_AGAIN) }
            else { next::<S, L, F>(Act::Bind, Stage::Binding, READS_AGAIN) },
))]
pub fn begin<S, L, F>(named: bool) -> Turn<S, L, F> {
    if named {
        Next::Ask(Act::Look, BindRun { stage: Stage::Looking, again: READS_AGAIN })
    } else {
        Next::Ask(Act::Bind, BindRun { stage: Stage::Binding, again: READS_AGAIN })
    }
}

#[cfg_attr(all(verus_keep_ghost, cell_model), verus_verify)]
impl BindRun {
    /// The next act after `told`, or the end.
    #[cfg_attr(all(verus_keep_ghost, cell_model), verus_spec(out =>
        ensures
            forall|act: Act<S, L>| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<Act<S, L>, Told<S, L, F>, Result<(), Unborn<F>>, BindRun>(out, ()),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            match (self.stage, told) {
                (_, Told::Failed(why)) => out == ends::<S, L, F>(Err(Unborn::Failed(why))),
                (Stage::Binding, Told::Bound) => out == next::<S, L, F>(Act::Look, Stage::Looking, self.again),
                (Stage::Looking, Told::Found(Found::Published)) => out == ends::<S, L, F>(Ok(())),
                (Stage::Looking, Told::Found(Found::Unpublished(head))) =>
                    out == next::<S, L, F>(Act::Publish(head), Stage::Publishing, self.again),
                (Stage::Looking, Told::Found(Found::Over(head))) =>
                    out == next::<S, L, F>(Act::GiveBack(head), Stage::GivingBack, 0),
                (Stage::Publishing, Told::Published) => out == ends::<S, L, F>(Ok(())),
                (Stage::Publishing, Told::Moved) => if self.again == 0 {
                    out == ends::<S, L, F>(Err(Unborn::Moving))
                } else {
                    out == next::<S, L, F>(Act::Look, Stage::Looking, (self.again - 1) as u8)
                },
                (Stage::GivingBack, Told::GivenBack) => out == ends::<S, L, F>(Err(Unborn::Over)),
                _ => out == ends::<S, L, F>(Err(Unborn::Unsettled)),
            },
    ))]
    pub fn on<S, L, F>(self, told: Told<S, L, F>) -> Turn<S, L, F> {
        let again = self.again;
        match (self.stage, told) {
            (_, Told::Failed(why)) => Next::Done(Err(Unborn::Failed(why))),
            (Stage::Binding, Told::Bound) => Next::Ask(Act::Look, BindRun { stage: Stage::Looking, again }),
            (Stage::Looking, Told::Found(Found::Published)) => Next::Done(Ok(())),
            (Stage::Looking, Told::Found(Found::Unpublished(head))) =>
                Next::Ask(Act::Publish(head), BindRun { stage: Stage::Publishing, again }),
            (Stage::Looking, Told::Found(Found::Over(head))) =>
                Next::Ask(Act::GiveBack(head), BindRun { stage: Stage::GivingBack, again: 0 }),
            (Stage::Publishing, Told::Published) => Next::Done(Ok(())),
            (Stage::Publishing, Told::Moved) => {
                if again == 0 { return Next::Done(Err(Unborn::Moving)); }
                Next::Ask(Act::Look, BindRun { stage: Stage::Looking, again: again - 1 })
            }
            (Stage::GivingBack, Told::GivenBack) => Next::Done(Err(Unborn::Over)),
            _ => Next::Done(Err(Unborn::Unsettled)),
        }
    }
}

#[cfg(not(verus_keep_ghost))]
impl<S, L, F> Law<Act<S, L>, Told<S, L, F>, Result<(), Unborn<F>>> for BindRun {}

#[cfg(all(verus_keep_ghost, not(cell_model)))]
#[verifier::external]
mod external_law {
    use super::{Act, BindRun, Law, Told, Unborn};
    use vstd::prelude::*;
    verus! {
        #[verifier::external]
        impl<S, L, F> Law<Act<S, L>, Told<S, L, F>, Result<(), Unborn<F>>> for BindRun {
            type Goal = ();
            open spec fn goal(&self) -> () { () }
            open spec fn awaits(&self, _request: Act<S, L>) -> bool { false }
            open spec fn answers(_request: Act<S, L>, _answer: Told<S, L, F>) -> bool { false }
            open spec fn meets(_goal: (), _end: Result<(), Unborn<F>>) -> bool { false }
            open spec fn left(&self) -> (nat, nat) { (0, 0) }
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, cell_model), verus_verify)]
impl<S, L, F> Plan<Act<S, L>, Told<S, L, F>, Result<(), Unborn<F>>> for BindRun {
    fn step(self, answer: Told<S, L, F>) -> Turn<S, L, F> {
        self.on(answer)
    }
}
