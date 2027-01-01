//! Which key of a pool wraps or opens a family's key, without the calls.
//!
//! A pool's key opens what it wrapped wherever one copy of it can be read. It wraps a new family key only after the
//! key home settled it. Both regions then hold it, or the serving region does and owes the recovery region the key while that
//! does not answer. A key still owed when the serving region is lost is lost with it, and so is every family key under it. No
//! other loss of a region takes the only key of a family that is stored in both. "Both regions" below is short for settled.
//! `verification/verus/kek_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan, contract::Law};
#[cfg(verus_keep_ghost)]
use {rtdb_effects::plan::contract::leads, vstd::prelude::*};

use crate::key_state::{self, CreateKey, KeyState};

/// What this process holds of the pool's key under a lease that runs.
#[derive(Clone, Copy)]
pub enum Leased {
    Nothing,
    /// It was read, perhaps in one region alone.
    Read,
    /// Both regions held it.
    Settled,
}

#[derive(Clone, Copy)]
pub enum Ask {
    /// Is there a lease that runs? The lease clock is read, for a lease that begins now.
    Lease,
    /// Read one copy.
    Read,
    /// Bring both regions to one state and read it.
    Settle,
    /// Draw a key, wrap it and store it where none stands. Both regions then have one state, which is read.
    Offer,
    /// Unwrap what was read.
    Open,
    /// Keep the key until its lease ends, unless the lease has ended.
    Keep { settled: bool },
}

pub enum Told<E> {
    Leased(Leased),
    Slot(KeyState),
    /// What both regions hold, and whether it is the key that was drawn.
    Offered { slot: KeyState, own: bool },
    Done,
    /// Whether the lease still ran.
    Kept(bool),
    Failed(E),
}

pub enum Refusal<E> {
    Failed(E),
    Missing,
    Destroyed,
    /// The lease ended before the key was open.
    Late,
    /// An answer belongs to another step.
    Stray,
}

/// The search for the key of one pool, waiting for the answer to `at`.
pub struct KekRun {
    at: Ask,
    seals: bool,
}

type End<E> = Result<(), Refusal<E>>;
type Step<E> = Next<Ask, KekRun, End<E>>;

#[cfg(verus_keep_ghost)]
verus! {

// The facts about one pool's key. They have no definition, so whatever is proved holds for every history.

/// A slot held the key when it was read, in one region at least.
pub uninterp spec fn stood() -> bool;
/// Both regions held the key.
pub uninterp spec fn both() -> bool;
/// Both regions held the tombstone, or a region that was read did.
pub uninterp spec fn tombstone() -> bool;
/// The key was open while its lease ran.
pub uninterp spec fn in_time() -> bool;

pub open spec fn answered<E>(ask: Ask, told: Told<E>) -> bool {
    match (ask, told) {
        (_, Told::Failed(_)) => true,
        (Ask::Lease, Told::Leased(held)) =>
            (!(held is Nothing) ==> stood() && in_time()) && (held is Settled ==> both()),
        (Ask::Read, Told::Slot(state)) => (state is Live ==> stood()) && (state is Destroyed ==> tombstone()),
        (Ask::Settle, Told::Slot(state)) => (state is Live ==> stood() && both()) && (state is Destroyed ==> tombstone()),
        (Ask::Offer, Told::Offered { slot, own }) => (slot is Live ==> stood() && both()) && (slot is Destroyed ==> tombstone()),
        (Ask::Open, Told::Done) => true,
        (Ask::Keep { settled }, Told::Kept(yes)) => yes ==> in_time(),
        _ => false,
    }
}

impl KekRun {
    pub closed spec fn to_seal(self) -> bool { self.seals }

    pub closed spec fn asks(self, ask: Ask) -> bool {
        &&& ask == self.at
        &&& match ask {
            Ask::Lease => true,
            Ask::Read => !self.seals,
            Ask::Settle | Ask::Offer => self.seals,
            Ask::Open => stood() && (self.seals ==> both()),
            Ask::Keep { settled } => stood() && settled == self.seals && (settled ==> both()),
        }
    }

    pub closed spec fn rest(self) -> nat {
        match self.at {
            Ask::Lease => 4,
            Ask::Read | Ask::Settle => 3,
            Ask::Offer => 2,
            Ask::Open => 1,
            Ask::Keep { .. } => 0,
        }
    }
}

/// A key that seals stood in both regions.
pub open spec fn true_of<E>(seals: bool, end: End<E>) -> bool {
    match end {
        Ok(()) => stood() && in_time() && (seals ==> both()),
        Err(Refusal::Destroyed) => tombstone(),
        Err(Refusal::Stray) => false,
        Err(_) => true,
    }
}

impl<E> Law<Ask, Told<E>, End<E>> for KekRun {
    type Goal = bool;

    open spec fn goal(&self) -> bool { self.to_seal() }

    open spec fn awaits(&self, request: Ask) -> bool { self.asks(request) }

    open spec fn answers(request: Ask, answer: Told<E>) -> bool { answered(request, answer) }

    open spec fn meets(seals: bool, end: End<E>) -> bool { true_of(seals, end) }

    open spec fn left(&self) -> (nat, nat) { (self.rest(), 0) }
}

} // verus!

/// `seals` says that the key is to wrap a new family key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures leads::<Ask, Told<E>, End<E>, KekRun>(out, seals),
))]
pub fn begin<E>(seals: bool) -> Step<E> { Next::Ask(Ask::Lease, KekRun { at: Ask::Lease, seals }) }

#[cfg(not(verus_keep_ghost))]
impl<E> Law<Ask, Told<E>, End<E>> for KekRun {}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<E> Plan<Ask, Told<E>, End<E>> for KekRun {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures answer matches Told::Failed(why) ==> out == Next::<Ask, KekRun, End<E>>::Done(Err(Refusal::Failed(why))),
    ))]
    fn step(self, answer: Told<E>) -> Step<E> {
        let KekRun { at, seals } = self;
        let at = match (at, answer) {
            (_, Told::Failed(why)) => return Next::Done(Err(Refusal::Failed(why))),
            (Ask::Lease, Told::Leased(Leased::Settled)) => return Next::Done(Ok(())),
            (Ask::Lease, Told::Leased(Leased::Read)) if !seals => return Next::Done(Ok(())),
            (Ask::Lease, Told::Leased(_)) => if seals { Ask::Settle } else { Ask::Read },
            (Ask::Read | Ask::Settle, Told::Slot(state)) => match key_state::create(state) {
                CreateKey::AlreadyLive => Ask::Open,
                CreateKey::RefuseDestroyed => return Next::Done(Err(Refusal::Destroyed)),
                CreateKey::Provision => {
                    if !seals { return Next::Done(Err(Refusal::Missing)); }
                    Ask::Offer
                }
            },
            (Ask::Offer, Told::Offered { slot, own }) => match key_state::create(slot) {
                CreateKey::AlreadyLive => if own { Ask::Keep { settled: seals } } else { Ask::Open },
                CreateKey::RefuseDestroyed => return Next::Done(Err(Refusal::Destroyed)),
                CreateKey::Provision => return Next::Done(Err(Refusal::Missing)),
            },
            (Ask::Open, Told::Done) => Ask::Keep { settled: seals },
            (Ask::Keep { .. }, Told::Kept(true)) => return Next::Done(Ok(())),
            (Ask::Keep { .. }, Told::Kept(false)) => return Next::Done(Err(Refusal::Late)),
            _ => return Next::Done(Err(Refusal::Stray)),
        };
        Next::Ask(at, KekRun { at, seals })
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_verify)]
pub(crate) enum Remote { Read, Settle, Offer, Open }

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_verify)]
pub(crate) enum Port { Lease, Keep(bool), Remote(Remote) }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Lease <==> ask is Lease,
        ask matches Ask::Keep { settled } ==> out == Port::Keep(settled),
        ask is Read ==> out == Port::Remote(Remote::Read),
        ask is Settle ==> out == Port::Remote(Remote::Settle),
        ask is Offer ==> out == Port::Remote(Remote::Offer),
        ask is Open ==> out == Port::Remote(Remote::Open),
))]
pub(crate) fn port(ask: Ask) -> Port {
    match ask {
        Ask::Lease => Port::Lease,
        Ask::Keep { settled } => Port::Keep(settled),
        Ask::Read => Port::Remote(Remote::Read),
        Ask::Settle => Port::Remote(Remote::Settle),
        Ask::Offer => Port::Remote(Remote::Offer),
        Ask::Open => Port::Remote(Remote::Open),
    }
}
