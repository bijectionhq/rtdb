//! How one answer comes to be held: by the one fill of the reader's own marker, or because the same bytes stand there.
//!
//! The run takes the tag of the marker with it, so there is no second fill. After a conflict, and in a later call after a fill
//! without an answer, only a read of the same bytes makes the answer count. `verification/verus/witness_fence` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan, contract::Law};
#[cfg(verus_keep_ghost)]
use {rtdb_effects::plan::contract::leads, vstd::prelude::*};

pub enum Ask<T> {
    /// Replace the marker that has this tag by the answer.
    Fill(T),
    /// Read what stands under the name, and compare it with the answer.
    Compare,
}

pub enum Told<E> {
    Filled,
    /// The marker is gone or has another tag.
    Changed,
    Same,
    /// Nothing, a marker or other bytes stand there.
    Other,
    /// The step failed, or nothing says what became of it.
    Failed(E),
}

/// A conflicted marker requires comparison even if another reader filled it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match replaced {
    Ok(true) => out is Filled,
    Ok(false) => out is Changed,
    Err(error) => out == Told::<E>::Failed(error),
}))]
pub(super) fn fill_step<E>(replaced: Result<bool, E>) -> Told<E> {
    match replaced {
        Ok(true) => Told::Filled,
        Ok(false) => Told::Changed,
        Err(error) => Told::Failed(error),
    }
}

/// Only a successful comparison can confirm the answer after the marker tag is spent.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match equal {
    Ok(true) => out is Same,
    Ok(false) => out is Other,
    Err(error) => out == Told::<E>::Failed(error),
}))]
pub(super) fn compare_step<E>(equal: Result<bool, E>) -> Told<E> {
    match equal {
        Ok(true) => Told::Same,
        Ok(false) => Told::Other,
        Err(error) => Told::Failed(error),
    }
}

pub enum Refusal<E> {
    /// The answer is not held, and this reader can't store it any more.
    Lost,
    Failed(E),
    /// An answer belongs to another request.
    Stray,
}

pub type End<E> = Result<(), Refusal<E>>;
pub type Turn<T, E> = Next<Ask<T>, HoldRun, End<E>>;

pub enum HoldRun {
    Filling,
    Comparing,
}

#[cfg(verus_keep_ghost)]
verus! {

// The facts about the answer at hand. They have no definition, so whatever is proved holds for every history.

/// The provider replaced this reader's marker by the answer.
pub uninterp spec fn filled() -> bool;
/// A fresh read returned the bytes of the answer.
pub uninterp spec fn same() -> bool;

pub open spec fn answered<T, E>(ask: Ask<T>, told: Told<E>) -> bool {
    match (ask, told) {
        (_, Told::Failed(_)) => true,
        (Ask::Fill(_), Told::Filled) => filled(),
        (Ask::Fill(_), Told::Changed) => true,
        (Ask::Compare, Told::Same) => same(),
        (Ask::Compare, Told::Other) => true,
        _ => false,
    }
}

impl<T, E> Law<Ask<T>, Told<E>, End<E>> for HoldRun {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Ask<T>) -> bool { (self is Filling) == (request is Fill) }

    open spec fn answers(request: Ask<T>, answer: Told<E>) -> bool { answered(request, answer) }

    open spec fn meets(goal: (), end: End<E>) -> bool { end is Ok ==> filled() || same() }

    open spec fn left(&self) -> (nat, nat) { (0, if self is Filling { 1 } else { 0 }) }
}

}

/// `tag` is that of this reader's own marker, as long as no fill of it was sent.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        leads::<Ask<T>, Told<E>, End<E>, HoldRun>(out, ()),
        match tag {
            Some(own) => out matches Next::Ask(Ask::Fill(sent), _) && sent == own,
            None => out matches Next::Ask(Ask::Compare, _),
        },
))]
pub fn begin<T, E>(tag: Option<T>) -> Turn<T, E> {
    match tag {
        Some(tag) => Next::Ask(Ask::Fill(tag), HoldRun::Filling),
        None => Next::Ask(Ask::Compare, HoldRun::Comparing),
    }
}

#[cfg(not(verus_keep_ghost))]
impl<T, E> Law<Ask<T>, Told<E>, End<E>> for HoldRun {}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T, E> Plan<Ask<T>, Told<E>, End<E>> for HoldRun {
    fn step(self, answer: Told<E>) -> Turn<T, E> {
        self.on(answer)
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl HoldRun {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            forall|ask: Ask<T>| #[trigger] answered(ask, answer) && ((self is Filling) == (ask is Fill))
                ==> leads::<Ask<T>, Told<E>, End<E>, HoldRun>(out, ()),
            out matches Next::Ask(_, next) ==> (self is Filling && next is Comparing),
            answer matches Told::Failed(error) ==> out == Next::Done(Err(Refusal::Failed(error))),
    ))]
    fn on<T, E>(self, answer: Told<E>) -> Turn<T, E> {
        match (self, answer) {
            (HoldRun::Filling, Told::Filled) | (HoldRun::Comparing, Told::Same) => Next::Done(Ok(())),
            (HoldRun::Filling, Told::Changed) => Next::Ask(Ask::Compare, HoldRun::Comparing),
            (HoldRun::Comparing, Told::Other) => Next::Done(Err(Refusal::Lost)),
            (_, Told::Failed(error)) => Next::Done(Err(Refusal::Failed(error))),
            _ => Next::Done(Err(Refusal::Stray)),
        }
    }
}
