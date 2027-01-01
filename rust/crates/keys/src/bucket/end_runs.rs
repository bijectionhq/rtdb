//! When a key generation is told as destroyed, without the calls.
//!
//! A generation has a slot in each of two regions. It is destroyed when both hold a tombstone, and nothing less is told as
//! that: a slot that was not read says nothing, and a tombstone in one region leaves a readable copy in the other
//! (`StateRun`). The destruction writes both tombstones and says "done" only after both writes had their answer (`EndRun`).
//! A write without an answer ends the run as failed, and the same destruction is made again.
//! `verification/verus/end_runs` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan, contract::Law};
#[cfg(verus_keep_ghost)]
use {rtdb_effects::plan::contract::leads, vstd::prelude::*};

use crate::key_state::{self, KeyState, RegionalKey};

#[derive(Clone, Copy)]
pub enum Region {
    Serving,
    Recovery,
}

#[cfg(verus_keep_ghost)]
verus! {

// The fact about the two slots. It has no definition, so whatever is proved holds for every history.

/// The slot of this region held this.
pub uninterp spec fn held(region: Region, state: KeyState) -> bool;

pub open spec fn tombstoned(region: Region) -> bool { held(region, KeyState::Destroyed) }

}

/// Replace what the slot of `region` holds by the tombstone.
pub struct Bury {
    pub region: Region,
}

pub enum Buried<E> {
    Done,
    Failed(E),
}

pub enum EndRefusal<E> {
    Failed(E),
    /// The media could keep a destroyed key, so a tombstone on them destroys nothing.
    Drifted,
}

/// The destruction of one generation, waiting for the tombstone in `region`.
pub struct EndRun {
    region: Region,
}

type EndStep<E> = Next<Bury, EndRun, Result<(), EndRefusal<E>>>;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn buried<E>(ask: Bury, told: Buried<E>) -> bool { told is Done ==> tombstoned(ask.region) }

impl EndRun {
    pub closed spec fn asks(self, ask: Bury) -> bool {
        ask.region == self.region && (self.region is Recovery ==> tombstoned(Region::Serving))
    }

    pub closed spec fn rest(self) -> nat { if self.region is Serving { 1 } else { 0 } }
}

/// Done says that both regions hold the tombstone.
pub open spec fn ended<E>(drifted: bool, end: Result<(), EndRefusal<E>>) -> bool {
    match end {
        Ok(()) => !drifted && tombstoned(Region::Serving) && tombstoned(Region::Recovery),
        Err(EndRefusal::Drifted) => drifted,
        Err(EndRefusal::Failed(_)) => true,
    }
}

impl<E> Law<Bury, Buried<E>, Result<(), EndRefusal<E>>> for EndRun {
    type Goal = bool;

    open spec fn goal(&self) -> bool { false }

    open spec fn awaits(&self, request: Bury) -> bool { self.asks(request) }

    open spec fn answers(request: Bury, answer: Buried<E>) -> bool { buried(request, answer) }

    open spec fn meets(drifted: bool, end: Result<(), EndRefusal<E>>) -> bool { ended(drifted, end) }

    open spec fn left(&self) -> (nat, nat) { (self.rest(), 0) }
}

} // verus!

/// `drifted` says that the media no longer forget a destroyed key. The serving region goes first: from its tombstone on,
/// nobody makes or opens the generation there.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures leads::<Bury, Buried<E>, Result<(), EndRefusal<E>>, EndRun>(out, drifted),
))]
pub fn destroy<E>(drifted: bool) -> EndStep<E> {
    if drifted { return Next::Done(Err(EndRefusal::Drifted)); }
    Next::Ask(Bury { region: Region::Serving }, EndRun { region: Region::Serving })
}

#[cfg(not(verus_keep_ghost))]
impl<E> Law<Bury, Buried<E>, Result<(), EndRefusal<E>>> for EndRun {}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<E> Plan<Bury, Buried<E>, Result<(), EndRefusal<E>>> for EndRun {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures answer matches Buried::Failed(why) ==> out == Next::<Bury, EndRun, Result<(), EndRefusal<E>>>::Done(Err(EndRefusal::Failed(why))),
    ))]
    fn step(self, answer: Buried<E>) -> EndStep<E> {
        match (answer, self.region) {
            (Buried::Failed(why), _) => Next::Done(Err(EndRefusal::Failed(why))),
            (Buried::Done, Region::Serving) => Next::Ask(Bury { region: Region::Recovery }, EndRun { region: Region::Recovery }),
            (Buried::Done, Region::Recovery) => Next::Done(Ok(())),
        }
    }
}

/// Read the slot of `region`.
pub struct Look {
    pub region: Region,
}

pub enum Seen<E> {
    Slot(KeyState),
    Failed(E),
}

/// The question where a generation stands, waiting for the slot of `region`.
pub struct StateRun {
    region: Region,
}

type StateStep<E> = Next<Look, StateRun, Result<RegionalKey, E>>;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn seen<E>(ask: Look, told: Seen<E>) -> bool {
    told matches Seen::Slot(state) ==> held(ask.region, state)
}

impl StateRun {
    pub closed spec fn asks(self, ask: Look) -> bool {
        ask.region == self.region && (self.region is Recovery ==> tombstoned(Region::Serving))
    }

    pub closed spec fn rest(self) -> nat { if self.region is Serving { 1 } else { 0 } }
}

/// What was told was read. A slot whose read failed gives no answer.
pub open spec fn stands<E>(end: Result<RegionalKey, E>) -> bool {
    match end {
        Ok(RegionalKey::Absent) => held(Region::Serving, KeyState::Absent),
        Ok(RegionalKey::Live) => held(Region::Serving, KeyState::Live),
        Ok(RegionalKey::Destroying) => tombstoned(Region::Serving),
        Ok(RegionalKey::Destroyed) => tombstoned(Region::Serving) && tombstoned(Region::Recovery),
        Err(_) => true,
    }
}

impl<E> Law<Look, Seen<E>, Result<RegionalKey, E>> for StateRun {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Look) -> bool { self.asks(request) }

    open spec fn answers(request: Look, answer: Seen<E>) -> bool { seen(request, answer) }

    open spec fn meets(goal: (), end: Result<RegionalKey, E>) -> bool { stands(end) }

    open spec fn left(&self) -> (nat, nat) { (self.rest(), 0) }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures leads::<Look, Seen<E>, Result<RegionalKey, E>, StateRun>(out, ()),
))]
pub fn state<E>() -> StateStep<E> { Next::Ask(Look { region: Region::Serving }, StateRun { region: Region::Serving }) }

#[cfg(not(verus_keep_ghost))]
impl<E> Law<Look, Seen<E>, Result<RegionalKey, E>> for StateRun {}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<E> Plan<Look, Seen<E>, Result<RegionalKey, E>> for StateRun {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures answer matches Seen::Failed(why) ==> out == Next::<Look, StateRun, Result<RegionalKey, E>>::Done(Err(why)),
    ))]
    fn step(self, answer: Seen<E>) -> StateStep<E> {
        match (answer, self.region) {
            (Seen::Failed(why), _) => Next::Done(Err(why)),
            (Seen::Slot(KeyState::Destroyed), Region::Serving) =>
                Next::Ask(Look { region: Region::Recovery }, StateRun { region: Region::Recovery }),
            (Seen::Slot(state), Region::Serving) => Next::Done(Ok(key_state::regional(state, None))),
            (Seen::Slot(state), Region::Recovery) => Next::Done(Ok(key_state::regional(KeyState::Destroyed, Some(state)))),
        }
    }
}
