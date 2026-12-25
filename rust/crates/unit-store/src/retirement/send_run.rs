//! The order in which an object comes to stand under a name: announced, asked for, stored, and only then told.
//!
//! The register of the name counts the send before it leaves, so a disposal that closes the database lists the name or this run
//! hears of it. The register counts the send off once the provider has answered, and that edit fails where the name was closed
//! in the meantime. So a caller hears of an object only when its bytes stand and its name was still open after that, and
//! whatever names the object comes later. A send without an answer is never counted off: its bytes can still arrive, and the
//! open count keeps the name from being closed before them. A run that is dropped leaves the count too.
//! `verification/verus/unit_retirement` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(verus_keep_ghost)]
use {rtdb_effects::plan::contract::{Law, leads}, vstd::prelude::*};

pub(super) enum Ask {
    /// Count one send in the register of the name.
    Announce,
    /// Read whether the disposal of the database refuses the write.
    Admit,
    /// Send the bytes, once.
    Send,
    /// Count the send off.
    CountOff,
}

pub(super) enum Told<T, E> {
    Done,
    /// The provider answered that it carried the send out.
    Stored(T),
    /// The send failed. `unknown` says that the bytes can still arrive.
    NotStored { error: E, unknown: bool },
    Failed(E),
}

pub(super) enum Refusal<E> {
    Failed(E),
    /// An answer belongs to another request.
    Stray,
}

pub(super) type End<T, E> = Result<T, Refusal<E>>;
pub(super) type Turn<T, E> = Next<Ask, SendRun<T, E>, End<T, E>>;

pub(super) enum SendRun<T, E> {
    Announcing,
    Admitting,
    Sending,
    /// Holds what the caller hears once the send is counted off.
    CountingOff(Result<T, E>),
}

#[cfg(verus_keep_ghost)]
verus! {

// The facts about the send at hand. They have no definition, so whatever is proved holds for every history.

/// The register counted the send while the name was open.
pub(super) uninterp spec fn announced() -> bool;
/// After that, no mark of a disposal refused the write.
pub(super) uninterp spec fn admitted() -> bool;
/// The write was refused before anything was sent.
pub(super) uninterp spec fn never_sent() -> bool;
/// The provider answered that the bytes stand, with this receipt.
pub(super) uninterp spec fn stands<T>(receipt: T) -> bool;
/// The provider refused the send for good, so its bytes never arrive.
pub(super) uninterp spec fn refused() -> bool;
/// The register counted the send off while the name was open.
pub(super) uninterp spec fn counted_off() -> bool;

pub(super) open spec fn answered<T, E>(ask: Ask, told: Told<T, E>) -> bool {
    match (ask, told) {
        (Ask::Announce, Told::Done) => announced(),
        (Ask::Admit, Told::Done) => admitted(),
        (Ask::Admit, Told::Failed(_)) => never_sent(),
        (Ask::Send, Told::Stored(receipt)) => stands(receipt),
        (Ask::Send, Told::NotStored { unknown, .. }) => unknown || refused(),
        (Ask::CountOff, Told::Done) => counted_off(),
        (_, Told::Failed(_)) => true,
        _ => false,
    }
}

/// What it takes to tell a caller that its object stands, so that something may name it.
pub(super) open spec fn may_be_named<T>(receipt: T) -> bool {
    announced() && admitted() && stands(receipt) && counted_off()
}

impl<T, E> SendRun<T, E> {
    pub(super) open spec fn asks(self, ask: Ask) -> bool {
        match (self, ask) {
            (SendRun::Announcing, Ask::Announce) => true,
            (SendRun::Admitting, Ask::Admit) => announced(),
            (SendRun::Sending, Ask::Send) => announced() && admitted(),
            (SendRun::CountingOff(kept), Ask::CountOff) => announced() && match kept {
                Ok(receipt) => admitted() && stands(receipt),
                Err(_) => never_sent() || refused(),
            },
            _ => false,
        }
    }

    pub(super) open spec fn rest(self) -> (nat, nat) {
        (0, match self {
            SendRun::Announcing => 3,
            SendRun::Admitting => 2,
            SendRun::Sending => 1,
            SendRun::CountingOff(_) => 0,
        })
    }
}

impl<T, E> Law<Ask, Told<T, E>, End<T, E>> for SendRun<T, E> {
    type Goal = ();

    open spec fn goal(&self) {}

    open spec fn awaits(&self, request: Ask) -> bool { self.asks(request) }

    open spec fn answers(request: Ask, answer: Told<T, E>) -> bool { answered(request, answer) }

    open spec fn meets(goal: (), end: End<T, E>) -> bool { end matches Ok(receipt) ==> may_be_named(receipt) }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures leads::<Ask, Told<T, E>, End<T, E>, SendRun<T, E>>(out, ())))]
pub(super) fn begin<T, E>() -> Turn<T, E> { Next::Ask(Ask::Announce, SendRun::Announcing) }

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T, E> Plan<Ask, Told<T, E>, End<T, E>> for SendRun<T, E> {
    fn step(self, answer: Told<T, E>) -> Turn<T, E> {
        match (self, answer) {
            (SendRun::Announcing, Told::Done) => Next::Ask(Ask::Admit, SendRun::Admitting),
            (SendRun::Admitting, Told::Done) => Next::Ask(Ask::Send, SendRun::Sending),
            (SendRun::Admitting, Told::Failed(error)) => Next::Ask(Ask::CountOff, SendRun::CountingOff(Err(error))),
            (SendRun::Sending, Told::Stored(receipt)) => Next::Ask(Ask::CountOff, SendRun::CountingOff(Ok(receipt))),
            (SendRun::Sending, Told::NotStored { error, unknown }) => {
                if unknown { return Next::Done(Err(Refusal::Failed(error))); }
                Next::Ask(Ask::CountOff, SendRun::CountingOff(Err(error)))
            }
            (SendRun::CountingOff(Ok(receipt)), Told::Done) => Next::Done(Ok(receipt)),
            (SendRun::CountingOff(Err(error)), Told::Done) => Next::Done(Err(Refusal::Failed(error))),
            (_, Told::Failed(error)) => Next::Done(Err(Refusal::Failed(error))),
            _ => Next::Done(Err(Refusal::Stray)),
        }
    }
}
