//! A key is served only under a lease that began before the key was read, without the reads.
//!
//! The lease ends one term after its beginning. So a key that is destroyed after the read is used for less than a term, and
//! one that was destroyed before the beginning is never served. "Destroyed" and "absent" are told only of a slot that was
//! read. A read that failed, or an answer to another question, is neither.
//! `verification/verus/lease_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan, contract::Law};
#[cfg(verus_keep_ghost)]
use {rtdb_effects::plan::contract::leads, vstd::prelude::*};

use crate::key_state::KeyState;

#[derive(Clone, Copy)]
pub enum Ask {
    /// Read the lease clock. The lease ends one term after this instant.
    Start,
    /// Read the slot that holds the wrapped key.
    Read,
    /// Unwrap what was read.
    Open,
    /// Keep the key until its lease ends, unless the lease has ended.
    Keep,
}

pub enum Told<E> {
    Done,
    Found(KeyState),
    /// Whether the lease still ran.
    Kept(bool),
    Failed(E),
}

pub enum Refusal<E> {
    Failed(E),
    Absent,
    Destroyed,
    /// The lease ended before the key was open.
    Late,
    /// An answer belongs to another step.
    Stray,
}

/// One opening of a key, waiting for the answer to `at`.
pub struct LeaseRun {
    at: Ask,
}

type End<E> = Result<(), Refusal<E>>;
type Step<E> = Next<Ask, LeaseRun, End<E>>;

#[cfg(verus_keep_ghost)]
verus! {

// The facts of one opening. They have no definition, so whatever is proved holds for every history.

/// The clock was read, before anything else.
pub uninterp spec fn began() -> bool;
/// The slot was read after that and held this.
pub uninterp spec fn held(state: KeyState) -> bool;
/// The bytes of that read gave a key.
pub uninterp spec fn opened() -> bool;
/// That key was open while the lease still ran.
pub uninterp spec fn in_time() -> bool;

pub open spec fn answered<E>(ask: Ask, told: Told<E>) -> bool {
    match (ask, told) {
        (_, Told::Failed(_)) => true,
        (Ask::Start, Told::Done) => began(),
        (Ask::Read, Told::Found(state)) => held(state),
        (Ask::Open, Told::Done) => opened(),
        (Ask::Keep, Told::Kept(yes)) => yes ==> in_time(),
        _ => false,
    }
}

impl LeaseRun {
    pub closed spec fn asks(self, ask: Ask) -> bool {
        &&& ask == self.at
        &&& !(ask is Start) ==> began()
        &&& ask is Open || ask is Keep ==> held(KeyState::Live)
        &&& ask is Keep ==> opened()
    }

    pub closed spec fn rest(self) -> nat {
        match self.at { Ask::Start => 3, Ask::Read => 2, Ask::Open => 1, Ask::Keep => 0 }
    }
}

pub open spec fn true_of<E>(end: End<E>) -> bool {
    match end {
        Ok(()) => began() && held(KeyState::Live) && opened() && in_time(),
        Err(Refusal::Absent) => held(KeyState::Absent),
        Err(Refusal::Destroyed) => held(KeyState::Destroyed),
        Err(Refusal::Stray) => false,
        Err(_) => true,
    }
}

impl<E> Law<Ask, Told<E>, End<E>> for LeaseRun {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Ask) -> bool { self.asks(request) }

    open spec fn answers(request: Ask, answer: Told<E>) -> bool { answered(request, answer) }

    open spec fn meets(goal: (), end: End<E>) -> bool { true_of(end) }

    open spec fn left(&self) -> (nat, nat) { (self.rest(), 0) }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures leads::<Ask, Told<E>, End<E>, LeaseRun>(out, ()),
))]
pub fn begin<E>() -> Step<E> { Next::Ask(Ask::Start, LeaseRun { at: Ask::Start }) }

#[cfg(not(verus_keep_ghost))]
impl<E> Law<Ask, Told<E>, End<E>> for LeaseRun {}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<E> Plan<Ask, Told<E>, End<E>> for LeaseRun {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures answer matches Told::Failed(why) ==> out == Next::<Ask, LeaseRun, End<E>>::Done(Err(Refusal::Failed(why))),
    ))]
    fn step(self, answer: Told<E>) -> Step<E> {
        let at = match (self.at, answer) {
            (_, Told::Failed(why)) => return Next::Done(Err(Refusal::Failed(why))),
            (Ask::Start, Told::Done) => Ask::Read,
            (Ask::Read, Told::Found(KeyState::Live)) => Ask::Open,
            (Ask::Read, Told::Found(KeyState::Absent)) => return Next::Done(Err(Refusal::Absent)),
            (Ask::Read, Told::Found(KeyState::Destroyed)) => return Next::Done(Err(Refusal::Destroyed)),
            (Ask::Open, Told::Done) => Ask::Keep,
            (Ask::Keep, Told::Kept(true)) => return Next::Done(Ok(())),
            (Ask::Keep, Told::Kept(false)) => return Next::Done(Err(Refusal::Late)),
            _ => return Next::Done(Err(Refusal::Stray)),
        };
        Next::Ask(at, LeaseRun { at })
    }
}
