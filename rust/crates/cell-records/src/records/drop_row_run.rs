//! How one row whose time is over is deleted, without its I/O. The two sweeps of receipts and the withdrawal of an unfinished
//! receipt run it.
//!
//! The row itself decides: the delete goes only over the write that was read and judged, so what another caller stores in its
//! place stays. A row that goes too early lets a repeated order act a second time. So nothing is deleted whose time was not
//! over, that something live still refers to, or for which the caller's right to delete was not read once more after both.
//! `verification/verus/drop_row_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use {rtdb_effects::plan::contract::{Law, fewer, leads}, vstd::prelude::*};

/// One act. `R` is the row as it was read, and `D` a delete of exactly that write.
pub enum Act<R, D> {
    /// Read the row, and judge whether its time is over.
    Read,
    /// Read whether something live still refers to the row.
    Refers(R),
    /// Read whether the caller may still delete, and whether the row's time is over by the bound that stands now.
    Stands(R),
    /// Delete the row, over the write that was read.
    Delete(R),
    /// Read what became of a delete without an answer.
    Settle(D),
}

/// What came of an act. `F` says why one failed.
pub enum Told<R, D, F> {
    Missing,
    /// The row does not decode, or it is not the row of its key. Or a record that could refer to it does not decode.
    Unreadable,
    Row { over: bool, row: R },
    Referred,
    Unreferred(R),
    Stands(R),
    Fenced,
    Deleted,
    /// The row was gone before this delete.
    Absent,
    /// Another write stands in its place.
    Replaced,
    /// The delete has no answer.
    Unknown(D),
    /// The delete that had no answer has not landed. It still can.
    Pending,
    /// The act failed. Nothing says that it did not land.
    Failed(F),
}

/// What became of the row.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
pub enum Dropped {
    /// The judged row is gone by this delete, or by another after this one had no answer.
    Deleted,
    /// It was gone already.
    Gone,
    /// It stays: its time is not over, or something live refers to it.
    Kept,
    /// It stays: the caller may not delete any more, or not by the bound that it had.
    Fenced,
    /// Another write stands in its place, and nobody judged it.
    Replaced,
    /// Nobody can judge it.
    Unreadable,
    /// Nothing says whether it is gone.
    Unsettled,
}

pub enum Unfinished<F> {
    /// The answer belongs to another act.
    Mismatch,
    Failed(F),
}

pub enum Stage {
    Reading,
    Referring,
    Standing,
    Deleting,
    Settling,
}

/// The deletion of one row, waiting for the answer to one act.
pub struct DropRowRun {
    pub stage: Stage,
}

pub type End<F> = Result<Dropped, Unfinished<F>>;
pub type Turn<R, D, F> = Next<Act<R, D>, DropRowRun, End<F>>;

/// What a page of rows left behind so far. A page that left a row nobody judged is not clean, and one that left a live row
/// comes back to it.
#[derive(Clone, Copy)]
pub struct Tally {
    pub deleted: usize,
    pub scanned: usize,
    pub deferred: usize,
    pub kept: usize,
    /// Some row of the pass has to be judged again.
    pub incomplete: bool,
    /// Some row of the pass is still needed.
    pub live: bool,
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

// The facts about the row at hand. They have no definition, so whatever is proved holds for every history.

/// The time of `row` is over, by a bound that only rises.
pub uninterp spec fn over<R>(row: R) -> bool;
/// Nothing live refers to `row`, by a read after `over` held.
pub uninterp spec fn unreferred<R>(row: R) -> bool;
/// The caller may delete `row`, by a read after both.
pub uninterp spec fn stands<R>(row: R) -> bool;
/// `delete` takes exactly the write of a row that was judged so.
pub uninterp spec fn sent<D>(delete: D) -> bool;
/// The judged write is not stored any more.
pub uninterp spec fn gone() -> bool;
/// The row was needed when it was read.
pub uninterp spec fn needed() -> bool;
/// The caller's right had ended, or its bound had moved.
pub uninterp spec fn fenced() -> bool;
/// Another write than the judged one is stored.
pub uninterp spec fn replaced() -> bool;

pub open spec fn judged<R>(row: R) -> bool { over(row) && unreferred(row) && stands(row) }

pub open spec fn answered<R, D, F>(act: Act<R, D>, told: Told<R, D, F>) -> bool {
    match (act, told) {
        (_, Told::Failed(_)) => true,
        (Act::Read, Told::Missing) => gone(),
        (Act::Read, Told::Unreadable) => true,
        (Act::Read, Told::Row { over: ended, row }) => if ended { over(row) } else { needed() },
        (Act::Refers(_), Told::Unreadable) => true,
        (Act::Refers(_), Told::Referred) => needed(),
        (Act::Refers(asked), Told::Unreferred(row)) => row == asked && unreferred(row),
        (Act::Stands(_), Told::Fenced) => fenced(),
        (Act::Stands(asked), Told::Stands(row)) => row == asked && stands(row),
        (Act::Delete(_), Told::Deleted | Told::Absent) => gone(),
        (Act::Delete(_), Told::Replaced) => replaced(),
        (Act::Delete(row), Told::Unknown(delete)) => judged(row) ==> sent(delete),
        (Act::Settle(_), Told::Absent) => gone(),
        (Act::Settle(_), Told::Replaced) => replaced(),
        (Act::Settle(_), Told::Pending) => true,
        _ => false,
    }
}

pub open spec fn asked<R, D, F>(act: Act<R, D>, stage: Stage) -> Turn<R, D, F> { Next::Ask(act, DropRowRun { stage }) }

pub open spec fn ended<R, D, F>(how: Dropped) -> Turn<R, D, F> { Next::Done(Ok(how)) }

impl DropRowRun {
    /// The run waits for the answer to `act`, and what `act` stands on is known.
    pub open spec fn asks<R, D>(self, act: Act<R, D>) -> bool {
        match (self.stage, act) {
            (Stage::Reading, Act::Read) => true,
            (Stage::Referring, Act::Refers(row)) => over(row),
            (Stage::Standing, Act::Stands(row)) => over(row) && unreferred(row),
            (Stage::Deleting, Act::Delete(row)) => judged(row),
            (Stage::Settling, Act::Settle(delete)) => sent(delete),
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (0, match self.stage {
            Stage::Reading => 4,
            Stage::Referring => 3,
            Stage::Standing => 2,
            Stage::Deleting => 1,
            Stage::Settling => 0,
        })
    }
}

impl<R, D, F> Law<Act<R, D>, Told<R, D, F>, End<F>> for DropRowRun {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Act<R, D>) -> bool { self.asks(request) }

    open spec fn answers(request: Act<R, D>, answer: Told<R, D, F>) -> bool { answered(request, answer) }

    open spec fn meets(goal: (), end: End<F>) -> bool {
        match end {
            Ok(Dropped::Deleted | Dropped::Gone) => gone(),
            Ok(Dropped::Kept) => needed(),
            Ok(Dropped::Fenced) => fenced(),
            Ok(Dropped::Replaced) => replaced(),
            Ok(Dropped::Unreadable | Dropped::Unsettled) => true,
            Err(_) => true,
        }
    }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

/// The row has to be judged again before a pass over it is clean.
pub open spec fn unjudged(how: Dropped) -> bool { how is Replaced || how is Unreadable || how is Unsettled || how is Fenced }

}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        leads::<Act<R, D>, Told<R, D, F>, End<F>, DropRowRun>(out, ()),
        out == asked::<R, D, F>(Act::Read, Stage::Reading),
))]
pub fn begin<R, D, F>() -> Turn<R, D, F> {
    Next::Ask(Act::Read, DropRowRun { stage: Stage::Reading })
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl DropRowRun {
    /// The next act after `told`, or the end.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            forall|act: Act<R, D>| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<Act<R, D>, Told<R, D, F>, End<F>, DropRowRun>(out, ()),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            match (self.stage, told) {
                (Stage::Reading, Told::Missing) => out == ended::<R, D, F>(Dropped::Gone),
                (Stage::Reading | Stage::Referring, Told::Unreadable) => out == ended::<R, D, F>(Dropped::Unreadable),
                (Stage::Reading, Told::Row { over: ended_, row }) => if ended_ {
                    out == asked::<R, D, F>(Act::Refers(row), Stage::Referring)
                } else {
                    out == ended::<R, D, F>(Dropped::Kept)
                },
                (Stage::Referring, Told::Referred) => out == ended::<R, D, F>(Dropped::Kept),
                (Stage::Referring, Told::Unreferred(row)) => out == asked::<R, D, F>(Act::Stands(row), Stage::Standing),
                (Stage::Standing, Told::Fenced) => out == ended::<R, D, F>(Dropped::Fenced),
                (Stage::Standing, Told::Stands(row)) => out == asked::<R, D, F>(Act::Delete(row), Stage::Deleting),
                (Stage::Deleting, Told::Deleted) => out == ended::<R, D, F>(Dropped::Deleted),
                (Stage::Deleting, Told::Absent) => out == ended::<R, D, F>(Dropped::Gone),
                (Stage::Deleting, Told::Unknown(delete)) => out == asked::<R, D, F>(Act::Settle(delete), Stage::Settling),
                (Stage::Deleting | Stage::Settling, Told::Replaced) => out == ended::<R, D, F>(Dropped::Replaced),
                (Stage::Settling, Told::Absent) => out == ended::<R, D, F>(Dropped::Deleted),
                (Stage::Settling, Told::Pending) => out == ended::<R, D, F>(Dropped::Unsettled),
                (_, Told::Failed(why)) => out == Next::<Act<R, D>, DropRowRun, End<F>>::Done(Err(Unfinished::Failed(why))),
                _ => out == Next::<Act<R, D>, DropRowRun, End<F>>::Done(Err(Unfinished::Mismatch)),
            },
    ))]
    pub fn on<R, D, F>(self, told: Told<R, D, F>) -> Turn<R, D, F> {
        let how = match (self.stage, told) {
            (Stage::Reading, Told::Missing) => Dropped::Gone,
            (Stage::Reading | Stage::Referring, Told::Unreadable) => Dropped::Unreadable,
            (Stage::Reading, Told::Row { over: true, row }) =>
                return Next::Ask(Act::Refers(row), DropRowRun { stage: Stage::Referring }),
            (Stage::Reading, Told::Row { over: false, .. }) => Dropped::Kept,
            (Stage::Referring, Told::Referred) => Dropped::Kept,
            (Stage::Referring, Told::Unreferred(row)) =>
                return Next::Ask(Act::Stands(row), DropRowRun { stage: Stage::Standing }),
            (Stage::Standing, Told::Fenced) => Dropped::Fenced,
            (Stage::Standing, Told::Stands(row)) =>
                return Next::Ask(Act::Delete(row), DropRowRun { stage: Stage::Deleting }),
            (Stage::Deleting, Told::Deleted) => Dropped::Deleted,
            (Stage::Deleting, Told::Absent) => Dropped::Gone,
            (Stage::Deleting, Told::Replaced) => Dropped::Replaced,
            (Stage::Deleting, Told::Unknown(delete)) =>
                return Next::Ask(Act::Settle(delete), DropRowRun { stage: Stage::Settling }),
            (Stage::Settling, Told::Absent) => Dropped::Deleted,
            (Stage::Settling, Told::Replaced) => Dropped::Replaced,
            (Stage::Settling, Told::Pending) => Dropped::Unsettled,
            (_, Told::Failed(why)) => return Next::Done(Err(Unfinished::Failed(why))),
            (_, _) => return Next::Done(Err(Unfinished::Mismatch)),
        };
        Next::Done(Ok(how))
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<R, D, F> Plan<Act<R, D>, Told<R, D, F>, End<F>> for DropRowRun {
    fn step(self, answer: Told<R, D, F>) -> Turn<R, D, F> {
        self.on(answer)
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl Tally {
    /// The tally of a page that goes on where the pass before it stopped.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        out == (Tally { deleted: 0, scanned: 0, deferred: 0, kept: 0, incomplete, live }),
    ))]
    pub fn resumed(incomplete: bool, live: bool) -> Self {
        Tally { deleted: 0, scanned: 0, deferred: 0, kept: 0, incomplete, live }
    }

    /// Counts one row. What a pass has to come back to is never forgotten.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        out.incomplete == (self.incomplete || unjudged(how)),
        out.live == (self.live || how is Kept),
        out.deleted == (if how is Deleted && self.deleted < usize::MAX { (self.deleted + 1) as usize } else { self.deleted }),
    ))]
    pub fn with(self, how: Dropped) -> Self {
        let scanned = self.scanned.saturating_add(1);
        match how {
            Dropped::Deleted => Tally { deleted: self.deleted.saturating_add(1), scanned, ..self },
            Dropped::Gone => Tally { scanned, ..self },
            Dropped::Kept => Tally { kept: self.kept.saturating_add(1), scanned, live: true, ..self },
            Dropped::Fenced | Dropped::Replaced | Dropped::Unreadable | Dropped::Unsettled =>
                Tally { deferred: self.deferred.saturating_add(1), scanned, incomplete: true, ..self },
        }
    }
}
