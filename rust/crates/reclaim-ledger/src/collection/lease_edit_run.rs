//! One attempt to change the row of a database's key leases, without its I/O.
//!
//! The row decides which segments wait for collection, and the hint is how a collector finds the row. So the first segment that
//! enters an empty row follows a hint that was written after the row was read. A cleaner that takes that hint wrote the row
//! again before ([`super::demand_run`]), and then this write loses. `verification/verus/lease_edit_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use {rtdb_effects::plan::contract::{Law, fewer, leads}, vstd::prelude::*};

/// One act. `H` is the row as it was read, with the change made.
pub enum Act<H> {
    /// Read the row and make the change.
    Read,
    /// Write the hint anew. The row was read before.
    Hint(H),
    /// Store the row over the write that was read.
    Store(H),
}

/// What came of an act. `F` says why one failed.
pub enum Told<H, F> {
    /// The row takes no change any more.
    Sealed,
    /// The row already says what the change would.
    Same,
    /// `first`: the row named no segment, and names one now.
    Changed { first: bool, row: H },
    Hinted(H),
    /// Somebody else changed the hint or the row after it was read.
    Moved,
    Stored,
    /// The act failed. Nothing says that it did not land.
    Failed(F),
}

pub enum Unfinished<F> {
    Sealed,
    /// Somebody else was faster. The next attempt reads the row again.
    Moved,
    /// The answer belongs to another act.
    Mismatch,
    Failed(F),
}

pub enum Stage {
    Reading,
    Hinting,
    Storing,
}

/// An attempt that waits for the answer to one act.
pub struct LeaseEditRun {
    pub stage: Stage,
}

pub type End<F> = Result<(), Unfinished<F>>;
pub type Turn<H, F> = Next<Act<H>, LeaseEditRun, End<F>>;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

// The facts about the row at hand. They have no definition, so whatever is proved holds for every history.

/// `row` names the first segment of a row that named none.
pub uninterp spec fn first_segment<H>(row: H) -> bool;
/// A hint was written after the reading that `row` goes over.
pub uninterp spec fn hinted<H>(row: H) -> bool;
/// The stored row says what the change asks for.
pub uninterp spec fn stands() -> bool;

pub open spec fn answered<H, F>(act: Act<H>, told: Told<H, F>) -> bool {
    match (act, told) {
        (_, Told::Failed(_)) => true,
        (Act::Read, Told::Sealed) => true,
        (Act::Read, Told::Same) => stands(),
        (Act::Read, Told::Changed { first, row }) => first == first_segment(row),
        (Act::Hint(before), Told::Hinted(row)) => row == before && hinted(row),
        (Act::Hint(_) | Act::Store(_), Told::Moved) => true,
        (Act::Store(_), Told::Stored) => stands(),
        _ => false,
    }
}

pub open spec fn asked<H, F>(act: Act<H>, stage: Stage) -> Turn<H, F> { Next::Ask(act, LeaseEditRun { stage }) }

pub open spec fn ended<H, F>(end: End<F>) -> Turn<H, F> { Next::Done(end) }

impl LeaseEditRun {
    /// The run waits for the answer to `act`, and what `act` stands on is known.
    pub open spec fn asks<H>(self, act: Act<H>) -> bool {
        match (self.stage, act) {
            (Stage::Reading, Act::Read) => true,
            (Stage::Hinting, Act::Hint(row)) => first_segment(row),
            (Stage::Storing, Act::Store(row)) => first_segment(row) ==> hinted(row),
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (0, match self.stage {
            Stage::Reading => 2,
            Stage::Hinting => 1,
            Stage::Storing => 0,
        })
    }
}

impl<H, F> Law<Act<H>, Told<H, F>, End<F>> for LeaseEditRun {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Act<H>) -> bool { self.asks(request) }

    open spec fn answers(request: Act<H>, answer: Told<H, F>) -> bool { answered(request, answer) }

    open spec fn meets(goal: (), end: End<F>) -> bool { end is Ok ==> stands() }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        leads::<Act<H>, Told<H, F>, End<F>, LeaseEditRun>(out, ()),
        out == asked::<H, F>(Act::Read, Stage::Reading),
))]
pub fn begin<H, F>() -> Turn<H, F> {
    Next::Ask(Act::Read, LeaseEditRun { stage: Stage::Reading })
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl LeaseEditRun {
    /// The next act after `told`, or the end.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            forall|act: Act<H>| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<Act<H>, Told<H, F>, End<F>, LeaseEditRun>(out, ()),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            match (self.stage, told) {
                (Stage::Reading, Told::Sealed) => out == ended::<H, F>(Err(Unfinished::Sealed)),
                (Stage::Reading, Told::Same) => out == ended::<H, F>(Ok(())),
                (Stage::Reading, Told::Changed { first, row }) => if first {
                    out == asked::<H, F>(Act::Hint(row), Stage::Hinting)
                } else {
                    out == asked::<H, F>(Act::Store(row), Stage::Storing)
                },
                (Stage::Hinting, Told::Hinted(row)) => out == asked::<H, F>(Act::Store(row), Stage::Storing),
                (Stage::Hinting | Stage::Storing, Told::Moved) => out == ended::<H, F>(Err(Unfinished::Moved)),
                (Stage::Storing, Told::Stored) => out == ended::<H, F>(Ok(())),
                (_, Told::Failed(why)) => out == ended::<H, F>(Err(Unfinished::Failed(why))),
                _ => out == ended::<H, F>(Err(Unfinished::Mismatch)),
            },
    ))]
    pub fn on<H, F>(self, told: Told<H, F>) -> Turn<H, F> {
        match (self.stage, told) {
            (Stage::Reading, Told::Sealed) => Next::Done(Err(Unfinished::Sealed)),
            (Stage::Reading, Told::Same) => Next::Done(Ok(())),
            (Stage::Reading, Told::Changed { first: true, row }) => Next::Ask(Act::Hint(row), LeaseEditRun { stage: Stage::Hinting }),
            (Stage::Reading, Told::Changed { first: false, row }) => Next::Ask(Act::Store(row), LeaseEditRun { stage: Stage::Storing }),
            (Stage::Hinting, Told::Hinted(row)) => Next::Ask(Act::Store(row), LeaseEditRun { stage: Stage::Storing }),
            (Stage::Hinting, Told::Moved) => Next::Done(Err(Unfinished::Moved)),
            (Stage::Storing, Told::Moved) => Next::Done(Err(Unfinished::Moved)),
            (Stage::Storing, Told::Stored) => Next::Done(Ok(())),
            (_, Told::Failed(why)) => Next::Done(Err(Unfinished::Failed(why))),
            (_, _) => Next::Done(Err(Unfinished::Mismatch)),
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<H, F> Plan<Act<H>, Told<H, F>, End<F>> for LeaseEditRun {
    fn step(self, answer: Told<H, F>) -> Turn<H, F> {
        self.on(answer)
    }
}
