//! In which order a decided rewind becomes the head that everybody reads, without the calls.
//!
//! The head is shown last. Before it stand the receipt that says what was undone, the opening that proves the restore, the
//! pack of its segment, the keys that open all three, and the timers of what comes back. A finisher that stops at any
//! place leaves the mark, and the next one begins again: it finds what is stored, or writes the same bytes.
//! `verification/verus/show_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use {rtdb_effects::plan::contract::{Law, leads}, vstd::prelude::*};

pub enum Ask {
    /// Read whether the archive names a pack of the restore's segment.
    Archived,
    /// Store that pack. Nobody can open it yet.
    Keep,
    /// Store the receipt under the order's key.
    Receipt,
    /// Store the opening of the restore's record.
    Opening,
    /// Make the keys durable that open what was stored.
    Keys,
    /// Name the pack in the archive.
    Publish,
    /// Read the receipt back.
    Reread,
    /// Arm the ends of the index stages that come back.
    Stages,
    /// Stage the row deadlines that come back.
    Deadlines,
    /// Seal the restored root as the private head.
    Park,
    /// Let every reader see that head.
    Show,
    /// Name the staged row deadlines in the head of a log whose heads have no scope.
    Roots,
}

pub enum Told<E> {
    Done,
    /// The answer to [`Ask::Archived`].
    Named(bool),
    /// Whether the receipt that was read is the one of this rewind.
    Same(bool),
    /// The deadlines stand as far as they must before the head is shown. Whether there are new roots of them.
    Staged(bool),
    /// The act failed, or nobody answered.
    Failed(E),
}

pub enum Refusal<E> {
    /// The mark can still stand, and whoever finds it finishes the restore.
    Failed(E),
    /// Another receipt stands under the order's key.
    Differs,
    /// An answer belongs to another step.
    Stray,
}

enum Stage {
    Archived,
    Keep,
    // Each says whether this run stored the pack, which then has to be named.
    Receipt { kept: bool },
    Opening { kept: bool },
    Keys { kept: bool },
    Publish,
    Reread,
    Stages,
    Deadlines,
    // Each says whether there are new roots of row deadlines.
    Park { staged: bool },
    Show { staged: bool },
    Roots,
}

/// The way of one rewind to the shown head, waiting for one answer.
pub struct ShowRun {
    /// The log's heads have a scope, so the private head carries the row deadlines.
    scoped: bool,
    stage: Stage,
}

type End<E> = Result<(), Refusal<E>>;
type Step<E> = Next<Ask, ShowRun, End<E>>;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

// The facts about the store and the head. They have no definition, so whatever is proved holds for every history.

/// The pack of the segment is stored, but only its keys open it and only the archive leads to it.
pub uninterp spec fn pack_stored() -> bool;
/// The archive names a pack of the segment, whose keys are durable.
pub uninterp spec fn archived() -> bool;
pub uninterp spec fn receipt_stored() -> bool;
pub uninterp spec fn opening_stored() -> bool;
/// The keys of everything that this run stored are durable.
pub uninterp spec fn keys_durable() -> bool;
/// The receipt under the order's key is the one of this rewind, and it was read with its durable keys.
pub uninterp spec fn receipt_read() -> bool;
pub uninterp spec fn stages_armed() -> bool;
pub uninterp spec fn deadlines_staged() -> bool;
/// The restored root is sealed as the private head.
pub uninterp spec fn parked() -> bool;
/// Every reader sees the restored head.
pub uninterp spec fn shown() -> bool;
/// The shown head names the row deadlines that come back, or none do.
pub uninterp spec fn deadlines_named() -> bool;

/// The pack is where the archive or this run's keys lead to it.
pub open spec fn held(kept: bool) -> bool { if kept { pack_stored() } else { archived() } }

/// Everything that the restored head rests on can be read by whoever opens it.
pub open spec fn whole() -> bool {
    archived() && receipt_stored() && opening_stored() && keys_durable() && receipt_read()
}

/// Whatever comes back has its timer.
pub open spec fn timed() -> bool { stages_armed() && deadlines_staged() }

pub open spec fn answered<E>(ask: Ask, told: Told<E>) -> bool {
    match (ask, told) {
        (_, Told::Failed(_)) => true,
        (Ask::Archived, Told::Named(named)) => named ==> archived(),
        (Ask::Keep, Told::Done) => pack_stored(),
        (Ask::Receipt, Told::Done) => receipt_stored(),
        (Ask::Opening, Told::Done) => opening_stored(),
        (Ask::Keys, Told::Done) => keys_durable(),
        (Ask::Publish, Told::Done) => archived(),
        (Ask::Reread, Told::Same(same)) => same ==> receipt_read(),
        (Ask::Stages, Told::Done) => stages_armed(),
        (Ask::Deadlines, Told::Staged(roots)) => deadlines_staged() && (!roots ==> deadlines_named()),
        (Ask::Park, Told::Done) => parked(),
        (Ask::Show, Told::Done) => shown(),
        (Ask::Roots, Told::Done) => deadlines_named(),
        _ => false,
    }
}

impl ShowRun {
    pub closed spec fn has_scope(self) -> bool { self.scoped }

    /// The run waits for the answer to `ask`, and what `ask` stands on is known.
    pub closed spec fn asks(self, ask: Ask) -> bool {
        match (self.stage, ask) {
            (Stage::Archived, Ask::Archived) => true,
            (Stage::Keep, Ask::Keep) => true,
            (Stage::Receipt { kept }, Ask::Receipt) => held(kept),
            (Stage::Opening { kept }, Ask::Opening) => held(kept) && receipt_stored(),
            // The keyring is closed over all three.
            (Stage::Keys { kept }, Ask::Keys) => held(kept) && receipt_stored() && opening_stored(),
            (Stage::Publish, Ask::Publish) => pack_stored() && receipt_stored() && opening_stored() && keys_durable(),
            (Stage::Reread, Ask::Reread) => archived() && receipt_stored() && opening_stored() && keys_durable(),
            (Stage::Stages, Ask::Stages) => whole(),
            (Stage::Deadlines, Ask::Deadlines) => whole() && stages_armed(),
            (Stage::Park { staged }, Ask::Park) => whole() && timed() && (!staged ==> deadlines_named()),
            (Stage::Show { staged }, Ask::Show) => whole() && timed() && parked() && (!staged ==> deadlines_named()),
            (Stage::Roots, Ask::Roots) => whole() && timed() && parked() && shown(),
            _ => false,
        }
    }

    pub closed spec fn rest(self) -> nat {
        match self.stage {
            Stage::Archived => 11,
            Stage::Keep => 10,
            Stage::Receipt { .. } => 9,
            Stage::Opening { .. } => 8,
            Stage::Keys { .. } => 7,
            Stage::Publish => 6,
            Stage::Reread => 5,
            Stage::Stages => 4,
            Stage::Deadlines => 3,
            Stage::Park { .. } => 2,
            Stage::Show { .. } => 1,
            Stage::Roots => 0,
        }
    }
}

/// A restore that is told as done is shown, and everything that its head rests on can be read.
pub open spec fn true_of<E>(scoped: bool, end: End<E>) -> bool {
    match end {
        Ok(_) => shown() && parked() && whole() && timed() && (scoped || deadlines_named()),
        Err(Refusal::Failed(_)) | Err(Refusal::Differs) => true,
        Err(Refusal::Stray) => false,
    }
}

impl<E> Law<Ask, Told<E>, End<E>> for ShowRun {
    type Goal = bool;

    open spec fn goal(&self) -> bool { self.has_scope() }

    open spec fn awaits(&self, request: Ask) -> bool { self.asks(request) }

    open spec fn answers(request: Ask, answer: Told<E>) -> bool { answered(request, answer) }

    open spec fn meets(scoped: bool, end: End<E>) -> bool { true_of(scoped, end) }

    open spec fn left(&self) -> (nat, nat) { (self.rest(), 0) }
}

} // verus!

/// The way to the head of a log whose heads have a scope or not (`scoped`), once the restored root is cut.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures leads::<Ask, Told<E>, End<E>, ShowRun>(out, scoped),
))]
pub fn begin<E>(scoped: bool) -> Step<E> { Next::Ask(Ask::Archived, ShowRun { scoped, stage: Stage::Archived }) }

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<E> Plan<Ask, Told<E>, End<E>> for ShowRun {
    fn step(self, answer: Told<E>) -> Step<E> {
        let scoped = self.scoped;
        match (self.stage, answer) {
            (_, Told::Failed(why)) => Next::Done(Err(Refusal::Failed(why))),
            (Stage::Archived, Told::Named(true)) =>
                Next::Ask(Ask::Receipt, ShowRun { scoped, stage: Stage::Receipt { kept: false } }),
            (Stage::Archived, Told::Named(false)) => Next::Ask(Ask::Keep, ShowRun { scoped, stage: Stage::Keep }),
            (Stage::Keep, Told::Done) => Next::Ask(Ask::Receipt, ShowRun { scoped, stage: Stage::Receipt { kept: true } }),
            (Stage::Receipt { kept }, Told::Done) => Next::Ask(Ask::Opening, ShowRun { scoped, stage: Stage::Opening { kept } }),
            (Stage::Opening { kept }, Told::Done) => Next::Ask(Ask::Keys, ShowRun { scoped, stage: Stage::Keys { kept } }),
            (Stage::Keys { kept: true }, Told::Done) => Next::Ask(Ask::Publish, ShowRun { scoped, stage: Stage::Publish }),
            (Stage::Keys { kept: false }, Told::Done) | (Stage::Publish, Told::Done) =>
                Next::Ask(Ask::Reread, ShowRun { scoped, stage: Stage::Reread }),
            (Stage::Reread, Told::Same(true)) => Next::Ask(Ask::Stages, ShowRun { scoped, stage: Stage::Stages }),
            (Stage::Reread, Told::Same(false)) => Next::Done(Err(Refusal::Differs)),
            (Stage::Stages, Told::Done) => Next::Ask(Ask::Deadlines, ShowRun { scoped, stage: Stage::Deadlines }),
            (Stage::Deadlines, Told::Staged(staged)) => Next::Ask(Ask::Park, ShowRun { scoped, stage: Stage::Park { staged } }),
            (Stage::Park { staged }, Told::Done) => Next::Ask(Ask::Show, ShowRun { scoped, stage: Stage::Show { staged } }),
            (Stage::Show { staged }, Told::Done) => if staged && !scoped {
                Next::Ask(Ask::Roots, ShowRun { scoped, stage: Stage::Roots })
            } else {
                Next::Done(Ok(()))
            },
            (Stage::Roots, Told::Done) => Next::Done(Ok(())),
            _ => Next::Done(Err(Refusal::Stray)),
        }
    }
}
