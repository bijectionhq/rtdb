//! The order in which the object of a certified root is written, without its reads and writes.
//!
//! The restorable floor comes first, so no root is published below a floor that its policy already gave up. Then the claim on
//! the root's pages is asked, and the register takes the root before its object exists, so a collection never finds the
//! object without its name. A flush cut and a job's root both go this way. A run that is dropped leaves a raised floor, which
//! only keeps excess history until a collection, or a registered root without an object, which the next registration passes.
//! `verification/verus/root_place` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan, contract::Law};
#[cfg(verus_keep_ghost)]
use {rtdb_effects::plan::contract::leads, vstd::prelude::*};

/// What the run asks for. `W` is the certified root with its pages, and `T` the same root once the register holds it.
pub enum Ask<W, T> {
    /// Put the floor of the root's policy in force. Does that policy still stand?
    Floor,
    /// Does the claim on the root's pages outlast the commit margin?
    Lease,
    /// Record what retires with the root, and have the register hold it.
    Register(W),
    /// Write the object of the root.
    Put(T),
}

pub enum Told<T, S, E> {
    Floored(bool),
    Outlasts(bool),
    Registered(T),
    Stored(S),
    Failed(E),
}

/// How the run ended. `S` is the stored object.
pub enum Placed<W, S> {
    /// The policy moved. The pages stand, and the floor is judged again.
    Moved(W),
    /// The claim could end before the root is published.
    Late,
    Stored(S),
}

pub enum Refusal<E> {
    Failed(E),
    /// An answer belongs to another step.
    Stray,
}

enum Stage<W> {
    Flooring { work: W },
    Leasing { work: W },
    Registering,
    Putting,
}

/// The placing of one root, waiting for one answer.
pub struct PlaceRun<W> {
    stage: Stage<W>,
}

type Step<W, T, S, E> = Next<Ask<W, T>, PlaceRun<W>, Result<Placed<W, S>, Refusal<E>>>;

#[cfg(verus_keep_ghost)]
verus! {

// The facts about the head, the register and the store at hand. They have no definition, so whatever is proved holds for
// every history.

/// The head has the floor that the root's policy calls for.
pub uninterp spec fn floor_stands() -> bool;
/// The claim on the root's pages outlasted the commit margin, asked after the floor.
pub uninterp spec fn outlasts() -> bool;
/// The register holds the root of `ticket`.
pub uninterp spec fn protects<T>(ticket: T) -> bool;
/// The object `stored` was written while the register held its root.
pub uninterp spec fn guarded<S>(stored: S) -> bool;

pub open spec fn answered<W, T, S, E>(ask: Ask<W, T>, told: Told<T, S, E>) -> bool {
    match (ask, told) {
        (_, Told::Failed(_)) => true,
        (Ask::Floor, Told::Floored(stands)) => stands ==> floor_stands(),
        (Ask::Lease, Told::Outlasts(lasts)) => lasts ==> outlasts(),
        (Ask::Register(_), Told::Registered(ticket)) => protects(ticket),
        (Ask::Put(ticket), Told::Stored(stored)) => protects(ticket) ==> guarded(stored),
        _ => false,
    }
}

impl<W> PlaceRun<W> {
    /// The run waits for the answer to `ask`, and what `ask` stands on is known.
    pub closed spec fn asks<T>(self, ask: Ask<W, T>) -> bool {
        match (self.stage, ask) {
            (Stage::Flooring { .. }, Ask::Floor) => true,
            (Stage::Leasing { .. }, Ask::Lease) => floor_stands(),
            (Stage::Registering, Ask::Register(_)) => floor_stands() && outlasts(),
            (Stage::Putting, Ask::Put(ticket)) => floor_stands() && outlasts() && protects(ticket),
            _ => false,
        }
    }

    pub closed spec fn rest(self) -> nat {
        match self.stage {
            Stage::Flooring { .. } => 3,
            Stage::Leasing { .. } => 2,
            Stage::Registering => 1,
            Stage::Putting => 0,
        }
    }
}

impl<W, T, S, E> Law<Ask<W, T>, Told<T, S, E>, Result<Placed<W, S>, Refusal<E>>> for PlaceRun<W> {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Ask<W, T>) -> bool { self.asks(request) }

    open spec fn answers(request: Ask<W, T>, answer: Told<T, S, E>) -> bool { answered(request, answer) }

    open spec fn meets(goal: (), end: Result<Placed<W, S>, Refusal<E>>) -> bool {
        match end {
            Ok(Placed::Stored(stored)) => floor_stands() && outlasts() && guarded(stored),
            Ok(_) => true,
            Err(refusal) => !(refusal is Stray),
        }
    }

    open spec fn left(&self) -> (nat, nat) { (0, self.rest()) }
}

/// The register takes a root only once its floor is in force and its pages are claimed for long enough.
pub proof fn a_root_is_registered_over_its_floor<W, T>(run: PlaceRun<W>, work: W)
    requires run.asks(Ask::<W, T>::Register(work)),
    ensures floor_stands(), outlasts(),
{
}

/// No object of a root is written before the register holds the root.
pub proof fn no_object_goes_before_its_name<W, T>(run: PlaceRun<W>, ticket: T)
    requires run.asks(Ask::<W, T>::Put(ticket)),
    ensures protects(ticket),
{
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures leads::<Ask<W, T>, Told<T, S, E>, Result<Placed<W, S>, Refusal<E>>, PlaceRun<W>>(out, ()),
))]
pub fn begin<W, T, S, E>(work: W) -> Step<W, T, S, E> {
    Next::Ask(Ask::Floor, PlaceRun { stage: Stage::Flooring { work } })
}

#[cfg(not(verus_keep_ghost))]
impl<W, T, S, E> Law<Ask<W, T>, Told<T, S, E>, Result<Placed<W, S>, Refusal<E>>> for PlaceRun<W> {}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<W, T, S, E> Plan<Ask<W, T>, Told<T, S, E>, Result<Placed<W, S>, Refusal<E>>> for PlaceRun<W> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures answer matches Told::Failed(cause)
            ==> out == Next::<Ask<W, T>, PlaceRun<W>, Result<Placed<W, S>, Refusal<E>>>::Done(Err(Refusal::Failed(cause))),
    ))]
    fn step(self, answer: Told<T, S, E>) -> Step<W, T, S, E> {
        match (self.stage, answer) {
            (Stage::Flooring { work }, Told::Floored(true)) => Next::Ask(Ask::Lease, PlaceRun { stage: Stage::Leasing { work } }),
            (Stage::Flooring { work }, Told::Floored(false)) => Next::Done(Ok(Placed::Moved(work))),
            (Stage::Leasing { work }, Told::Outlasts(true)) => Next::Ask(Ask::Register(work), PlaceRun { stage: Stage::Registering }),
            (Stage::Leasing { .. }, Told::Outlasts(false)) => Next::Done(Ok(Placed::Late)),
            (Stage::Registering, Told::Registered(ticket)) => Next::Ask(Ask::Put(ticket), PlaceRun { stage: Stage::Putting }),
            (Stage::Putting, Told::Stored(stored)) => Next::Done(Ok(Placed::Stored(stored))),
            (_, Told::Failed(why)) => Next::Done(Err(Refusal::Failed(why))),
            _ => Next::Done(Err(Refusal::Stray)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    type Run = Step<u8, u8, u8, ()>;

    fn told(run: Run, answer: Told<u8, u8, ()>) -> Run {
        let Next::Ask(_, run) = run else { panic!("the run ended") };
        run.step(answer)
    }

    #[test]
    fn a_root_is_registered_only_over_its_floor_and_a_lasting_claim() {
        let floored = || told(begin(7), Told::Floored(true));
        assert!(matches!(told(begin(7), Told::Floored(false)), Next::Done(Ok(Placed::Moved(7)))));
        assert!(matches!(told(floored(), Told::Outlasts(false)), Next::Done(Ok(Placed::Late))));
        let registering = told(floored(), Told::Outlasts(true));
        assert!(matches!(registering, Next::Ask(Ask::Register(7), _)));
        let putting = told(registering, Told::Registered(8));
        assert!(matches!(putting, Next::Ask(Ask::Put(8), _)));
        assert!(matches!(told(putting, Told::Stored(9)), Next::Done(Ok(Placed::Stored(9)))));
        assert!(matches!(told(floored(), Told::Floored(true)), Next::Done(Err(Refusal::Stray))));
    }
}
