//! Whether the segment that can hold a database's birth may lose its keys, without the reads.
//!
//! The birth record proves where the database came from and how far back a restore may go. So a copy of it stands outside
//! the segment first. A copy that is still under way is none.
//! `verification/verus/birth_run` mounts this file.

#![allow(unexpected_cfgs)]

use super::own_birth::BirthCopy;
use rtdb_effects::plan::{Next, Plan};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use {rtdb_effects::plan::contract::{Law, leads}, vstd::prelude::*};

pub enum Ask {
    /// Say whether the database was born of another one.
    Born,
    /// Say whether the head, or the archive of a log without scoped heads, holds a copy of the birth.
    Copy,
}

pub enum Told<E> {
    Yes(bool),
    Failed(E),
}

pub enum Refusal<E> {
    Failed(E),
    /// The birth is owed, and no copy of it stands.
    Missing,
}

enum Stage {
    Born,
    Copy,
}

/// The question about one segment, waiting for one answer.
pub struct BirthRun {
    owes: BirthCopy,
    stage: Stage,
}

type End<E> = Result<(), Refusal<E>>;
type Step<E> = Next<Ask, BirthRun, End<E>>;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

// The facts about the database. They have no definition, so whatever is proved holds for every history.

pub uninterp spec fn born_of_another() -> bool;
/// A copy of the birth stands outside its segment.
pub uninterp spec fn copied() -> bool;

pub open spec fn answered<E>(ask: Ask, told: Told<E>) -> bool {
    match (ask, told) {
        (_, Told::Failed(_)) => true,
        (Ask::Born, Told::Yes(yes)) => yes == born_of_another(),
        (Ask::Copy, Told::Yes(yes)) => yes ==> copied(),
    }
}

impl BirthRun {
    pub closed spec fn over(self) -> BirthCopy { self.owes }

    pub closed spec fn asks(self, ask: Ask) -> bool {
        match (self.stage, ask) {
            (Stage::Born, Ask::Born) => self.owes is IfBornOfAnother,
            (Stage::Copy, Ask::Copy) => true,
            _ => false,
        }
    }

    pub closed spec fn rest(self) -> nat { match self.stage { Stage::Born => 1, Stage::Copy => 0 } }
}

pub open spec fn true_of<E>(owes: BirthCopy, end: End<E>) -> bool {
    match end {
        Ok(_) => owes is No || (owes is IfBornOfAnother && !born_of_another()) || copied(),
        Err(_) => true,
    }
}

impl<E> Law<Ask, Told<E>, End<E>> for BirthRun {
    type Goal = BirthCopy;

    open spec fn goal(&self) -> BirthCopy { self.over() }

    open spec fn awaits(&self, request: Ask) -> bool { self.asks(request) }

    open spec fn answers(request: Ask, answer: Told<E>) -> bool { answered(request, answer) }

    open spec fn meets(owes: BirthCopy, end: End<E>) -> bool { true_of(owes, end) }

    open spec fn left(&self) -> (nat, nat) { (self.rest(), 0) }
}

} // verus!

/// `owes` is what [`copy`](super::own_birth::copy) says of the segment.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures leads::<Ask, Told<E>, End<E>, BirthRun>(out, owes),
))]
pub fn begin<E>(owes: BirthCopy) -> Step<E> {
    match owes {
        BirthCopy::No => Next::Done(Ok(())),
        BirthCopy::Owed => Next::Ask(Ask::Copy, BirthRun { owes, stage: Stage::Copy }),
        BirthCopy::IfBornOfAnother => Next::Ask(Ask::Born, BirthRun { owes, stage: Stage::Born }),
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<E> Plan<Ask, Told<E>, End<E>> for BirthRun {
    fn step(self, answer: Told<E>) -> Step<E> {
        let owes = self.owes;
        match (self.stage, answer) {
            (_, Told::Failed(why)) => Next::Done(Err(Refusal::Failed(why))),
            (Stage::Born, Told::Yes(false)) => Next::Done(Ok(())),
            (Stage::Born, Told::Yes(true)) => Next::Ask(Ask::Copy, BirthRun { owes, stage: Stage::Copy }),
            (Stage::Copy, Told::Yes(true)) => Next::Done(Ok(())),
            (Stage::Copy, Told::Yes(false)) => Next::Done(Err(Refusal::Missing)),
        }
    }
}
