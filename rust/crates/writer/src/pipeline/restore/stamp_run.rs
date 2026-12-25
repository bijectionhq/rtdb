//! In which order a stamped head becomes the one that everybody reads, without the calls.
//!
//! The receipt stands before the pack that the bucket keeps by position, because a restore that a declared loss gave up has
//! another word under its key already. Its writer then leaves nothing at a position that the next writer uses. The head is
//! parked and shown only after both. A finisher that stops at any place leaves the mark, and the next one begins again.
//! `verification/verus/stamp_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use {rtdb_effects::plan::contract::{Law, leads}, vstd::prelude::*};

pub enum Ask {
    /// Store the receipt under the order's key, and make the keys durable that open it.
    Receipt,
    /// Read whether the archive names a pack of the stamp's segment.
    Archived,
    /// Store that pack, make its keys durable and name it in the archive.
    Keep,
    /// Seal the stamped root as the private head.
    Park,
    /// Let every reader see that head.
    Show,
}

pub enum Told<E> {
    Done,
    /// The answer to [`Ask::Archived`].
    Named(bool),
    /// The act failed, or nobody answered.
    Failed(E),
}

pub enum Refusal<E> {
    /// The mark can still stand, and whoever finds it finishes the restore.
    Failed(E),
    /// An answer belongs to another step.
    Stray,
}

/// The way of a stamp to the head, waiting for one answer.
pub enum StampRun {
    Receipt,
    Archived,
    Keep,
    Park,
    Show,
}

type End<E> = Result<(), Refusal<E>>;
type Step<E> = Next<Ask, StampRun, End<E>>;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

// The facts about the stamp. They have no definition, so whatever is proved holds for every history.

/// The receipt of this stamp stands under the order's key, and durable keys open it.
pub uninterp spec fn receipted() -> bool;
/// The archive names a pack of the stamp's segment, and durable keys open it.
pub uninterp spec fn archived() -> bool;
/// The private head stands on the stamped root.
pub uninterp spec fn parked() -> bool;
/// Every reader sees that head.
pub uninterp spec fn shown() -> bool;

pub open spec fn answered<E>(ask: Ask, told: Told<E>) -> bool {
    match (ask, told) {
        (_, Told::Failed(_)) => true,
        (Ask::Receipt, Told::Done) => receipted(),
        (Ask::Archived, Told::Named(yes)) => yes ==> archived(),
        (Ask::Keep, Told::Done) => archived(),
        (Ask::Park, Told::Done) => parked(),
        (Ask::Show, Told::Done) => shown(),
        _ => false,
    }
}

impl StampRun {
    pub open spec fn asks(self, ask: Ask) -> bool {
        match (self, ask) {
            (StampRun::Receipt, Ask::Receipt) => true,
            (StampRun::Archived, Ask::Archived) => receipted(),
            (StampRun::Keep, Ask::Keep) => receipted(),
            (StampRun::Park, Ask::Park) => receipted() && archived(),
            (StampRun::Show, Ask::Show) => receipted() && archived() && parked(),
            _ => false,
        }
    }

    pub open spec fn rest(self) -> nat {
        match self {
            StampRun::Receipt => 4,
            StampRun::Archived => 3,
            StampRun::Keep => 2,
            StampRun::Park => 1,
            StampRun::Show => 0,
        }
    }
}

pub open spec fn true_of<E>(end: End<E>) -> bool {
    match end {
        Ok(_) => receipted() && archived() && parked() && shown(),
        Err(Refusal::Failed(_)) => true,
        Err(Refusal::Stray) => false,
    }
}

impl<E> Law<Ask, Told<E>, End<E>> for StampRun {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Ask) -> bool { self.asks(request) }

    open spec fn answers(request: Ask, answer: Told<E>) -> bool { answered(request, answer) }

    open spec fn meets(_goal: (), end: End<E>) -> bool { true_of(end) }

    open spec fn left(&self) -> (nat, nat) { (self.rest(), 0) }
}

} // verus!

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures leads::<Ask, Told<E>, End<E>, StampRun>(out, ()),
))]
pub fn begin<E>() -> Step<E> { Next::Ask(Ask::Receipt, StampRun::Receipt) }

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<E> Plan<Ask, Told<E>, End<E>> for StampRun {
    fn step(self, answer: Told<E>) -> Step<E> {
        match (self, answer) {
            (_, Told::Failed(why)) => Next::Done(Err(Refusal::Failed(why))),
            (StampRun::Receipt, Told::Done) => Next::Ask(Ask::Archived, StampRun::Archived),
            (StampRun::Archived, Told::Named(true)) => Next::Ask(Ask::Park, StampRun::Park),
            (StampRun::Archived, Told::Named(false)) => Next::Ask(Ask::Keep, StampRun::Keep),
            (StampRun::Keep, Told::Done) => Next::Ask(Ask::Park, StampRun::Park),
            (StampRun::Park, Told::Done) => Next::Ask(Ask::Show, StampRun::Show),
            (StampRun::Show, Told::Done) => Next::Done(Ok(())),
            _ => Next::Done(Err(Refusal::Stray)),
        }
    }
}
