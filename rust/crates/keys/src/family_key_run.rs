//! When a family's key, or a key below it, stands in the key home, without the calls.
//!
//! A key is made once under its name. Where one stands it is kept, and where the tombstone stands nothing is made again. A
//! caller that brings its own key, such as a Cell that takes over a family, is told that it stands only after the stored one
//! was compared with it. `verification/verus/family_key_run` mounts this file.
//!
//! "Both regions" is short for what the key home settled. Both hold it, or the serving region does and owes the recovery
//! region the new key. A tombstone may stand in the serving region alone: that is enough to make no key, and it is no evidence
//! of destruction.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan, contract::Law};
#[cfg(verus_keep_ghost)]
use {rtdb_effects::plan::contract::leads, vstd::prelude::*};

use crate::key_state::{self, CreateKey, KeyState};

#[derive(Clone, Copy)]
pub enum Ask {
    /// Bring both regions to one state and read it.
    Look,
    /// Wrap a key and store it where none stands. Both regions then have one state, which is read.
    Offer,
    /// Compare the stored key with the one that the caller brought.
    Compare,
}

pub enum Told<E> {
    /// What both regions hold.
    Slot(KeyState),
    Same(bool),
    Failed(E),
}

pub enum Refusal<E> {
    Failed(E),
    Destroyed,
    /// No key stands after one was offered.
    Missing,
    /// Another key stands than the one that the caller brought.
    Other,
    /// An answer belongs to another step.
    Stray,
}

/// The keeping of one key, waiting for the answer to `at`.
pub struct FamilyKeyRun {
    at: Ask,
    brought: bool,
}

type End<E> = Result<(), Refusal<E>>;
type Step<E> = Next<Ask, FamilyKeyRun, End<E>>;

#[cfg(verus_keep_ghost)]
verus! {

// The facts about one name. They have no definition, so whatever is proved holds for every history.

/// Both regions held this.
pub uninterp spec fn both(state: KeyState) -> bool;
/// The stored key is the one that the caller brought.
pub uninterp spec fn same() -> bool;

pub open spec fn answered<E>(ask: Ask, told: Told<E>) -> bool {
    match (ask, told) {
        (_, Told::Failed(_)) => true,
        (Ask::Look | Ask::Offer, Told::Slot(state)) => both(state),
        (Ask::Compare, Told::Same(yes)) => yes <==> same(),
        _ => false,
    }
}

impl FamilyKeyRun {
    pub closed spec fn brings(self) -> bool { self.brought }

    pub closed spec fn asks(self, ask: Ask) -> bool {
        &&& ask == self.at
        &&& ask is Offer ==> both(KeyState::Absent)
        &&& ask is Compare ==> self.brought && both(KeyState::Live)
    }

    pub closed spec fn rest(self) -> nat {
        match self.at { Ask::Look => 2, Ask::Offer => 1, Ask::Compare => 0 }
    }
}

pub open spec fn true_of<E>(brought: bool, end: End<E>) -> bool {
    match end {
        Ok(()) => both(KeyState::Live) && (brought ==> same()),
        Err(Refusal::Destroyed) => both(KeyState::Destroyed),
        Err(Refusal::Missing) => both(KeyState::Absent),
        Err(Refusal::Other) => brought && !same(),
        Err(Refusal::Stray) => false,
        Err(Refusal::Failed(_)) => true,
    }
}

impl<E> Law<Ask, Told<E>, End<E>> for FamilyKeyRun {
    type Goal = bool;

    open spec fn goal(&self) -> bool { self.brings() }

    open spec fn awaits(&self, request: Ask) -> bool { self.asks(request) }

    open spec fn answers(request: Ask, answer: Told<E>) -> bool { answered(request, answer) }

    open spec fn meets(brought: bool, end: End<E>) -> bool { true_of(brought, end) }

    open spec fn left(&self) -> (nat, nat) { (self.rest(), 0) }
}

} // verus!

/// `brought` says that the caller has the key and wants no other.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures leads::<Ask, Told<E>, End<E>, FamilyKeyRun>(out, brought),
))]
pub fn begin<E>(brought: bool) -> Step<E> { Next::Ask(Ask::Look, FamilyKeyRun { at: Ask::Look, brought }) }

#[cfg(not(verus_keep_ghost))]
impl<E> Law<Ask, Told<E>, End<E>> for FamilyKeyRun {}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<E> Plan<Ask, Told<E>, End<E>> for FamilyKeyRun {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures answer matches Told::Failed(why) ==> out == Next::<Ask, FamilyKeyRun, End<E>>::Done(Err(Refusal::Failed(why))),
    ))]
    fn step(self, answer: Told<E>) -> Step<E> {
        let FamilyKeyRun { at, brought } = self;
        match (at, answer) {
            (_, Told::Failed(why)) => Next::Done(Err(Refusal::Failed(why))),
            (Ask::Look | Ask::Offer, Told::Slot(state)) => match key_state::create(state) {
                CreateKey::RefuseDestroyed => Next::Done(Err(Refusal::Destroyed)),
                CreateKey::AlreadyLive => {
                    if !brought { return Next::Done(Ok(())); }
                    Next::Ask(Ask::Compare, FamilyKeyRun { at: Ask::Compare, brought })
                }
                CreateKey::Provision => match at {
                    Ask::Look => Next::Ask(Ask::Offer, FamilyKeyRun { at: Ask::Offer, brought }),
                    _ => Next::Done(Err(Refusal::Missing)),
                },
            },
            (Ask::Compare, Told::Same(true)) => Next::Done(Ok(())),
            (Ask::Compare, Told::Same(false)) => Next::Done(Err(Refusal::Other)),
            _ => Next::Done(Err(Refusal::Stray)),
        }
    }
}
