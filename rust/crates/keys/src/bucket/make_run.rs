//! When a new key generation is told as made, without the calls.
//!
//! A generation wraps keys only after both regions hold it: a region that is lost would otherwise take the only copy of the
//! key with it. The serving region's slot decides which bytes the generation has. The recovery region then takes these very
//! bytes, or shows that it has them. A tombstone in either region refuses the generation for good.
//! `verification/verus/make_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan, contract::Law};
#[cfg(verus_keep_ghost)]
use {rtdb_effects::plan::contract::leads, vstd::prelude::*};

use crate::key_state::{self, CreateKey, KeyState, MirrorKey};

/// How often the serving slot is read. A create that lost shows the slot bound, so a second read finds what won.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const ROUNDS: u8 = 8;

#[derive(Clone, Copy)]
pub enum What {
    /// Read the serving slot, and keep the bytes that it holds.
    Look,
    /// Draw a key, wrap it, and bind the bytes in the serving slot if that is free. Keep them.
    Offer,
    /// Bind the kept bytes in the recovery slot if that is free.
    Copy,
    /// Read the recovery slot.
    LookCopy,
}

/// One request. Bytes that were kept in an earlier round are gone.
#[derive(Clone, Copy)]
pub struct Ask {
    pub what: What,
    pub round: u8,
}

pub enum Told<E> {
    Slot(KeyState),
    /// Whether the slot was free and took the bytes.
    Bound(bool),
    /// The recovery slot, and whether it holds the kept bytes.
    Copied { slot: KeyState, same: bool },
    Failed(E),
}

pub enum Refusal<E> {
    Failed(E),
    /// The media could keep a destroyed key, so none is made on them.
    Drifted,
    Destroyed,
    /// The recovery region holds another object under the name.
    Diverged,
    /// The serving slot was bound for every create and free for every read.
    Unbound,
    /// An answer belongs to another step.
    Stray,
}

/// The making of one generation, waiting for the answer to `what`.
pub struct MakeRun {
    what: What,
    round: u8,
}

type End<E> = Result<u8, Refusal<E>>;
type Step<E> = Next<Ask, MakeRun, End<E>>;

#[cfg(verus_keep_ghost)]
verus! {

// The facts about the two slots. They have no definition, so whatever is proved holds for every history.

/// The serving slot held the bytes that the port kept in this round.
pub uninterp spec fn serves(round: u8) -> bool;
/// The recovery slot held the bytes that the port kept in this round.
pub uninterp spec fn copied(round: u8) -> bool;
/// A tombstone was read in the slot of a region.
pub uninterp spec fn tombstone() -> bool;

pub open spec fn answered<E>(ask: Ask, told: Told<E>) -> bool {
    match (ask.what, told) {
        (_, Told::Failed(_)) => true,
        (What::Look, Told::Slot(state)) => (state is Live ==> serves(ask.round)) && (state is Destroyed ==> tombstone()),
        (What::Offer, Told::Bound(yes)) => yes ==> serves(ask.round),
        (What::Copy, Told::Bound(yes)) => yes ==> copied(ask.round),
        (What::LookCopy, Told::Copied { slot, same }) =>
            (slot is Live && same ==> copied(ask.round)) && (slot is Destroyed ==> tombstone()),
        _ => false,
    }
}

impl MakeRun {
    pub closed spec fn asks(self, ask: Ask) -> bool {
        &&& ask.what == self.what && ask.round == self.round
        &&& ask.what is Copy || ask.what is LookCopy ==> serves(ask.round)
    }

    pub closed spec fn rest(self) -> (nat, nat) {
        (if self.round < ROUNDS { (ROUNDS - self.round) as nat } else { 0 },
            match self.what { What::Look => 3, What::Offer => 2, What::Copy => 1, What::LookCopy => 0 })
    }
}

/// A generation is told as made only when both regions held the same bytes of it, on media that forget a destroyed key.
pub open spec fn true_of<E>(drifted: bool, end: End<E>) -> bool {
    match end {
        Ok(round) => !drifted && serves(round) && copied(round),
        Err(Refusal::Destroyed) => tombstone(),
        Err(Refusal::Drifted) => drifted,
        Err(Refusal::Stray) => false,
        Err(_) => true,
    }
}

impl<E> Law<Ask, Told<E>, End<E>> for MakeRun {
    type Goal = bool;

    open spec fn goal(&self) -> bool { false }

    open spec fn awaits(&self, request: Ask) -> bool { self.asks(request) }

    open spec fn answers(request: Ask, answer: Told<E>) -> bool { answered(request, answer) }

    open spec fn meets(drifted: bool, end: End<E>) -> bool { true_of(drifted, end) }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

} // verus!

/// `drifted` says that the media no longer forget a destroyed key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures leads::<Ask, Told<E>, End<E>, MakeRun>(out, drifted),
))]
pub fn begin<E>(drifted: bool) -> Step<E> {
    if drifted { return Next::Done(Err(Refusal::Drifted)); }
    Next::Ask(Ask { what: What::Look, round: 0 }, MakeRun { what: What::Look, round: 0 })
}

#[cfg(not(verus_keep_ghost))]
impl<E> Law<Ask, Told<E>, End<E>> for MakeRun {}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<E> Plan<Ask, Told<E>, End<E>> for MakeRun {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures answer matches Told::Failed(why) ==> out == Next::<Ask, MakeRun, End<E>>::Done(Err(Refusal::Failed(why))),
    ))]
    fn step(self, answer: Told<E>) -> Step<E> {
        let MakeRun { what, round } = self;
        let what = match (what, answer) {
            (_, Told::Failed(why)) => return Next::Done(Err(Refusal::Failed(why))),
            (What::Look, Told::Slot(state)) => match key_state::create(state) {
                CreateKey::Provision => What::Offer,
                CreateKey::AlreadyLive => What::Copy,
                CreateKey::RefuseDestroyed => return Next::Done(Err(Refusal::Destroyed)),
            },
            (What::Offer, Told::Bound(true)) => What::Copy,
            // Another creator bound the name first, and its generation counts.
            (What::Offer, Told::Bound(false)) => {
                if round >= ROUNDS - 1 { return Next::Done(Err(Refusal::Unbound)); }
                return Next::Ask(Ask { what: What::Look, round: round + 1 }, MakeRun { what: What::Look, round: round + 1 });
            }
            (What::Copy, Told::Bound(true)) => return Next::Done(Ok(round)),
            (What::Copy, Told::Bound(false)) => What::LookCopy,
            (What::LookCopy, Told::Copied { slot, same }) => return Next::Done(match key_state::mirror(slot, same) {
                MirrorKey::Held => Ok(round),
                MirrorKey::RefuseDestroyed => Err(Refusal::Destroyed),
                MirrorKey::Diverged => Err(Refusal::Diverged),
            }),
            _ => return Next::Done(Err(Refusal::Stray)),
        };
        Next::Ask(Ask { what, round }, MakeRun { what, round })
    }
}
