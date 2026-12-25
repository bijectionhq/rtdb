//! One attempt to write down what the keepers of a dropped segment answered, without its I/O.
//!
//! The row of the owed release decides. It goes only over the reading in which every member had settled: a row that goes
//! while a member still owes leaves its bytes on disk, and nobody asks for them again.
//! `verification/verus/release_row_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use {rtdb_effects::plan::contract::{Law, fewer, leads}, vstd::prelude::*};

/// One act. `H` is the row as it was read, with the answers written in.
pub enum Act<H> {
    /// Read the row and write the answers in ([`settle_row`](super::release::settle_row)).
    Read,
    Delete(H),
    Store(H),
}

/// What came of an act. `F` says why one failed.
pub enum Told<H, F> {
    /// No row is stored.
    Gone,
    /// The row names other members than the ones that were asked.
    Other,
    /// Every member settled.
    Paid(H),
    /// A member still owes, and the answers say something new.
    Changed(H),
    /// A member still owes, and the row says all that is known.
    Same,
    /// Whether the write went through over the row that was read.
    Written(bool),
    /// The act failed. Nothing says that it did not land.
    Failed(F),
}

pub enum Unfinished<F> {
    /// Somebody else changed the row after it was read. The next attempt reads it again.
    Moved,
    /// The row names other members than the ones that were asked.
    Other,
    /// The answer belongs to another act.
    Mismatch,
    Failed(F),
}

pub enum Stage {
    Reading,
    Deleting,
    Storing,
}

/// An attempt that waits for the answer to one act.
pub struct ReleaseRowRun {
    pub stage: Stage,
}

/// `true` once nobody owes any more.
pub type End<F> = Result<bool, Unfinished<F>>;
pub type Turn<H, F> = Next<Act<H>, ReleaseRowRun, End<F>>;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

// The facts about the segment at hand. They have no definition, so whatever is proved holds for every history.

/// In `row` every member of the segment settled, and its key is gone from both regions.
pub uninterp spec fn paid<H>(row: H) -> bool;
/// `row` keeps every debt that no answer settled.
pub uninterp spec fn faithful<H>(row: H) -> bool;
/// The row is gone, and every member had settled before.
pub uninterp spec fn cleared() -> bool;

pub open spec fn answered<H, F>(act: Act<H>, told: Told<H, F>) -> bool {
    match (act, told) {
        (_, Told::Failed(_)) => true,
        (Act::Read, Told::Gone) => cleared(),
        (Act::Read, Told::Paid(row)) => paid(row),
        (Act::Read, Told::Changed(row)) => faithful(row),
        (Act::Read, Told::Other | Told::Same) => true,
        (Act::Delete(row), Told::Written(yes)) => yes && paid(row) ==> cleared(),
        (Act::Store(_), Told::Written(_)) => true,
        _ => false,
    }
}

pub open spec fn asked<H, F>(act: Act<H>, stage: Stage) -> Turn<H, F> { Next::Ask(act, ReleaseRowRun { stage }) }

pub open spec fn ended<H, F>(end: End<F>) -> Turn<H, F> { Next::Done(end) }

impl ReleaseRowRun {
    /// The run waits for the answer to `act`, and what `act` stands on is known.
    pub open spec fn asks<H>(self, act: Act<H>) -> bool {
        match (self.stage, act) {
            (Stage::Reading, Act::Read) => true,
            (Stage::Deleting, Act::Delete(row)) => paid(row),
            (Stage::Storing, Act::Store(row)) => faithful(row),
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) { (0, if self.stage is Reading { 1 } else { 0 }) }
}

impl<H, F> Law<Act<H>, Told<H, F>, End<F>> for ReleaseRowRun {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Act<H>) -> bool { self.asks(request) }

    open spec fn answers(request: Act<H>, answer: Told<H, F>) -> bool { answered(request, answer) }

    /// An ended database is forgotten once each of its rows was told as cleared.
    open spec fn meets(goal: (), end: End<F>) -> bool { end == Ok::<bool, Unfinished<F>>(true) ==> cleared() }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        leads::<Act<H>, Told<H, F>, End<F>, ReleaseRowRun>(out, ()),
        out == asked::<H, F>(Act::Read, Stage::Reading),
))]
pub fn begin<H, F>() -> Turn<H, F> {
    Next::Ask(Act::Read, ReleaseRowRun { stage: Stage::Reading })
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl ReleaseRowRun {
    /// The next act after `told`, or the end.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            forall|act: Act<H>| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<Act<H>, Told<H, F>, End<F>, ReleaseRowRun>(out, ()),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            match (self.stage, told) {
                (Stage::Reading, Told::Gone) => out == ended::<H, F>(Ok(true)),
                (Stage::Reading, Told::Other) => out == ended::<H, F>(Err(Unfinished::Other)),
                (Stage::Reading, Told::Paid(row)) => out == asked::<H, F>(Act::Delete(row), Stage::Deleting),
                (Stage::Reading, Told::Changed(row)) => out == asked::<H, F>(Act::Store(row), Stage::Storing),
                (Stage::Reading, Told::Same) => out == ended::<H, F>(Ok(false)),
                (Stage::Deleting, Told::Written(true)) => out == ended::<H, F>(Ok(true)),
                (Stage::Storing, Told::Written(true)) => out == ended::<H, F>(Ok(false)),
                (Stage::Deleting | Stage::Storing, Told::Written(false)) => out == ended::<H, F>(Err(Unfinished::Moved)),
                (_, Told::Failed(why)) => out == ended::<H, F>(Err(Unfinished::Failed(why))),
                _ => out == ended::<H, F>(Err(Unfinished::Mismatch)),
            },
    ))]
    pub fn on<H, F>(self, told: Told<H, F>) -> Turn<H, F> {
        match (self.stage, told) {
            (Stage::Reading, Told::Gone) => Next::Done(Ok(true)),
            (Stage::Reading, Told::Other) => Next::Done(Err(Unfinished::Other)),
            (Stage::Reading, Told::Paid(row)) => Next::Ask(Act::Delete(row), ReleaseRowRun { stage: Stage::Deleting }),
            (Stage::Reading, Told::Changed(row)) => Next::Ask(Act::Store(row), ReleaseRowRun { stage: Stage::Storing }),
            (Stage::Reading, Told::Same) => Next::Done(Ok(false)),
            (Stage::Deleting, Told::Written(true)) => Next::Done(Ok(true)),
            (Stage::Storing, Told::Written(true)) => Next::Done(Ok(false)),
            (Stage::Deleting, Told::Written(false)) => Next::Done(Err(Unfinished::Moved)),
            (Stage::Storing, Told::Written(false)) => Next::Done(Err(Unfinished::Moved)),
            (_, Told::Failed(why)) => Next::Done(Err(Unfinished::Failed(why))),
            (_, _) => Next::Done(Err(Unfinished::Mismatch)),
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<H, F> Plan<Act<H>, Told<H, F>, End<F>> for ReleaseRowRun {
    fn step(self, answer: Told<H, F>) -> Turn<H, F> {
        self.on(answer)
    }
}
