//! When the secret of a database exists, without the calls.
//!
//! The secret is drawn once and stored wrapped by generation 1 of the database's series. It is stored only after that
//! generation is in both regions, so no lost region takes the only key of a stored secret. What stands afterwards is read
//! back, whoever stored it, and only that is served: of two first writers both take one secret.
//! `verification/verus/secret_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(verus_keep_ghost)]
use {rtdb_effects::plan::contract::{Law, leads}, vstd::prelude::*};

#[derive(Clone, Copy)]
pub enum Ask {
    /// Read the stored record and open it.
    Open,
    /// Make generation 1 in both regions.
    Key,
    /// Draw a secret, wrap it by generation 1, and store it unless a record stands.
    Store,
    /// Read the stored record again and open it.
    ReadBack,
}

pub enum Told<E> {
    /// Whether a record stands. It opened, and its keys are held.
    Opened(bool),
    Done,
    Failed(E),
}

pub enum Refusal<E> {
    Failed(E),
    /// No record stands after it was stored.
    Gone,
    /// An answer belongs to another step.
    Stray,
}

/// The search for one secret, waiting for the answer to `at`.
pub struct SecretRun {
    at: Ask,
}

type End<E> = Result<(), Refusal<E>>;
type Step<E> = Next<Ask, SecretRun, End<E>>;

#[cfg(verus_keep_ghost)]
verus! {

// The facts about one secret. They have no definition, so whatever is proved holds for every history.

/// The stored record was read and opened.
pub uninterp spec fn served() -> bool;
/// Both regions held generation 1.
pub uninterp spec fn durable() -> bool;
/// The store was asked to keep a new secret, and answered.
pub uninterp spec fn stored() -> bool;

pub open spec fn answered<E>(ask: Ask, told: Told<E>) -> bool {
    match (ask, told) {
        (_, Told::Failed(_)) => true,
        (Ask::Open | Ask::ReadBack, Told::Opened(yes)) => yes ==> served(),
        (Ask::Key, Told::Done) => durable(),
        (Ask::Store, Told::Done) => stored(),
        _ => false,
    }
}

/// What is asked. A secret goes to the store only under a durable key.
pub open spec fn may_ask(ask: Ask) -> bool {
    match ask {
        Ask::Open | Ask::Key => true,
        Ask::Store => durable(),
        Ask::ReadBack => durable() && stored(),
    }
}

impl SecretRun {
    pub closed spec fn asks(self, ask: Ask) -> bool { ask == self.at && may_ask(ask) }

    pub closed spec fn rest(self) -> nat {
        match self.at { Ask::Open => 3, Ask::Key => 2, Ask::Store => 1, Ask::ReadBack => 0 }
    }
}

pub open spec fn true_of<E>(end: End<E>) -> bool {
    match end {
        Ok(()) => served(),
        Err(Refusal::Gone) => durable() && stored(),
        Err(Refusal::Stray) => false,
        Err(Refusal::Failed(_)) => true,
    }
}

impl<E> Law<Ask, Told<E>, End<E>> for SecretRun {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Ask) -> bool { self.asks(request) }

    open spec fn answers(request: Ask, answer: Told<E>) -> bool { answered(request, answer) }

    open spec fn meets(goal: (), end: End<E>) -> bool { true_of(end) }

    open spec fn left(&self) -> (nat, nat) { (self.rest(), 0) }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures leads::<Ask, Told<E>, End<E>, SecretRun>(out, ()),
))]
pub fn begin<E>() -> Step<E> { Next::Ask(Ask::Open, SecretRun { at: Ask::Open }) }

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<E> Plan<Ask, Told<E>, End<E>> for SecretRun {
    fn step(self, answer: Told<E>) -> Step<E> {
        let at = match (self.at, answer) {
            (_, Told::Failed(why)) => return Next::Done(Err(Refusal::Failed(why))),
            (Ask::Open | Ask::ReadBack, Told::Opened(true)) => return Next::Done(Ok(())),
            (Ask::Open, Told::Opened(false)) => Ask::Key,
            (Ask::Key, Told::Done) => Ask::Store,
            (Ask::Store, Told::Done) => Ask::ReadBack,
            (Ask::ReadBack, Told::Opened(false)) => return Next::Done(Err(Refusal::Gone)),
            _ => return Next::Done(Err(Refusal::Stray)),
        };
        Next::Ask(at, SecretRun { at })
    }
}
