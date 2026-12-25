//! Which bytes are the key of one generation of a pool, without the calls.
//!
//! A key is used only after both key buckets held the same wrapped bytes. A new one is drawn only after both were asked and
//! neither held any. So the loss of one bucket never puts a second key under a generation that is in use: the copy that is
//! left goes back to where it is missing. A key opens what it sealed wherever one copy of it can be read, and a bucket that
//! does not answer is told as that, never as a missing key. `verification/verus/pool_key_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(verus_keep_ghost)]
use {rtdb_effects::plan::contract::{Law, leads}, vstd::prelude::*};

/// `W` is a wrapped key as it is stored.
pub(super) enum Ask<W> {
    Primary,
    Replica,
    /// Make a key and wrap it, without storing it.
    Draw,
    /// Store these bytes in the primary bucket where it holds none.
    Keep(W),
    /// Read the primary bucket after another node stored its key first.
    PrimaryAgain,
    /// Store these bytes in the replica bucket, or compare them with those that it holds.
    Mirror(W),
}

pub(super) enum Told<W, E> {
    /// The bucket holds these bytes, or these bytes were drawn or stored.
    Held(W),
    Nothing,
    /// The bucket holds bytes already.
    Taken,
    /// The bucket does not answer.
    Silent(E),
    /// The replica holds other bytes.
    Other,
    Failed(E),
}

pub(super) enum Refusal<E> {
    /// The primary bucket answered that it holds no such key, and no other copy was found.
    Missing,
    /// The two buckets hold different keys.
    Disagree,
    Failed(E),
    /// An answer belongs to another request.
    Stray,
}

pub(super) type End<W, E> = Result<W, Refusal<E>>;
pub(super) type Turn<W, E> = Next<Ask<W>, PoolKeyRun<E>, End<W, E>>;

pub(super) enum At<E> {
    Primary,
    /// Holds the error of a primary bucket that did not answer.
    Replica(Option<E>),
    Draw,
    Keep,
    PrimaryAgain,
    Mirror,
}

pub(super) struct PoolKeyRun<E> {
    pub(super) at: At<E>,
    /// The key is to be used, so both buckets have to hold it. Otherwise it only opens what it sealed.
    pub(super) uses: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

// The facts about one generation. They have no definition, so whatever is proved holds for every history.

pub(super) uninterp spec fn primary_held<W>(wrapped: W) -> bool;
pub(super) uninterp spec fn replica_held<W>(wrapped: W) -> bool;
/// The bucket answered that it holds no such key.
pub(super) uninterp spec fn primary_empty() -> bool;
pub(super) uninterp spec fn replica_empty() -> bool;

pub(super) open spec fn answered<W, E>(ask: Ask<W>, told: Told<W, E>) -> bool {
    match (ask, told) {
        (_, Told::Failed(_)) => true,
        (Ask::Primary | Ask::PrimaryAgain, Told::Held(wrapped)) => primary_held(wrapped),
        (Ask::Primary | Ask::PrimaryAgain, Told::Nothing) => primary_empty(),
        (Ask::Primary | Ask::PrimaryAgain | Ask::Replica, Told::Silent(_)) => true,
        (Ask::Replica, Told::Held(wrapped)) => replica_held(wrapped),
        (Ask::Replica, Told::Nothing) => replica_empty(),
        (Ask::Draw, Told::Held(_)) => true,
        (Ask::Keep(sent), Told::Held(wrapped)) => wrapped == sent && primary_held(wrapped),
        (Ask::Keep(_), Told::Taken) => true,
        (Ask::Mirror(sent), Told::Held(wrapped)) => wrapped == sent && replica_held(wrapped),
        (Ask::Mirror(_), Told::Other) => true,
        _ => false,
    }
}

/// A key that is used stood in both buckets, and one that opens stood in one.
pub(super) open spec fn may_serve<W>(uses: bool, wrapped: W) -> bool {
    if uses { primary_held(wrapped) && replica_held(wrapped) } else { primary_held(wrapped) || replica_held(wrapped) }
}

pub(super) open spec fn true_of<W, E>(uses: bool, end: End<W, E>) -> bool {
    match end {
        Ok(wrapped) => may_serve(uses, wrapped),
        Err(Refusal::Missing) => primary_empty(),
        Err(_) => true,
    }
}

impl<E> PoolKeyRun<E> {
    pub(super) open spec fn asks<W>(self, ask: Ask<W>) -> bool {
        match (self.at, ask) {
            (At::Primary, Ask::Primary) => true,
            (At::Replica(silent), Ask::Replica) => silent is None ==> primary_empty(),
            (At::Draw, Ask::Draw) => self.uses && primary_empty() && replica_empty(),
            (At::Keep, Ask::Keep(_)) => self.uses && primary_empty(),
            (At::PrimaryAgain, Ask::PrimaryAgain) => self.uses,
            (At::Mirror, Ask::Mirror(wrapped)) => self.uses && primary_held(wrapped),
            _ => false,
        }
    }

    pub(super) open spec fn rest(self) -> (nat, nat) {
        (0, match self.at {
            At::Primary => 5,
            At::Replica(_) => 4,
            At::Draw => 3,
            At::Keep => 2,
            At::PrimaryAgain => 1,
            At::Mirror => 0,
        })
    }
}

impl<W, E> Law<Ask<W>, Told<W, E>, End<W, E>> for PoolKeyRun<E> {
    type Goal = bool;

    open spec fn goal(&self) -> bool { self.uses }

    open spec fn awaits(&self, request: Ask<W>) -> bool { self.asks(request) }

    open spec fn answers(request: Ask<W>, answer: Told<W, E>) -> bool { answered(request, answer) }

    open spec fn meets(goal: bool, end: End<W, E>) -> bool { true_of(goal, end) }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

/// `uses` says that the key will seal or sign, and is made where there is none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures leads::<Ask<W>, Told<W, E>, End<W, E>, PoolKeyRun<E>>(out, uses)))]
pub(super) fn begin<W, E>(uses: bool) -> Turn<W, E> { Next::Ask(Ask::Primary, PoolKeyRun { at: At::Primary, uses }) }

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<W, E> Plan<Ask<W>, Told<W, E>, End<W, E>> for PoolKeyRun<E> {
    fn step(self, answer: Told<W, E>) -> Turn<W, E> {
        let uses = self.uses;
        match (self.at, answer) {
            (At::Primary | At::PrimaryAgain | At::Keep, Told::Held(wrapped)) => {
                if !uses { return Next::Done(Ok(wrapped)); }
                Next::Ask(Ask::Mirror(wrapped), PoolKeyRun { at: At::Mirror, uses })
            }
            (At::Primary, Told::Nothing) => Next::Ask(Ask::Replica, PoolKeyRun { at: At::Replica(None), uses }),
            (At::Primary, Told::Silent(error)) => {
                if uses { return Next::Done(Err(Refusal::Failed(error))); }
                Next::Ask(Ask::Replica, PoolKeyRun { at: At::Replica(Some(error)), uses })
            }
            (At::Replica(silent), Told::Held(wrapped)) => {
                if !uses { return Next::Done(Ok(wrapped)); }
                if let Some(error) = silent { return Next::Done(Err(Refusal::Failed(error))); }
                Next::Ask(Ask::Keep(wrapped), PoolKeyRun { at: At::Keep, uses })
            }
            (At::Replica(Some(error)), Told::Nothing) => Next::Done(Err(Refusal::Failed(error))),
            (At::Replica(None), Told::Nothing) => {
                if !uses { return Next::Done(Err(Refusal::Missing)); }
                Next::Ask(Ask::Draw, PoolKeyRun { at: At::Draw, uses })
            }
            (At::Draw, Told::Held(wrapped)) => Next::Ask(Ask::Keep(wrapped), PoolKeyRun { at: At::Keep, uses }),
            (At::Keep, Told::Taken) => Next::Ask(Ask::PrimaryAgain, PoolKeyRun { at: At::PrimaryAgain, uses }),
            (At::PrimaryAgain, Told::Nothing) => Next::Done(Err(Refusal::Missing)),
            (At::Mirror, Told::Held(wrapped)) => Next::Done(Ok(wrapped)),
            (At::Mirror, Told::Other) => Next::Done(Err(Refusal::Disagree)),
            (_, Told::Failed(error) | Told::Silent(error)) => Next::Done(Err(Refusal::Failed(error))),
            _ => Next::Done(Err(Refusal::Stray)),
        }
    }
}
