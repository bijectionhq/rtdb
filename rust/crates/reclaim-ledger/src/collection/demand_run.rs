//! Whether a database still has segments to collect, and the end of the hint that says so, without its I/O.
//!
//! The row of the key leases decides, and the hint only leads to it. A registration writes the hint first and then its
//! segment into the row. So the hint goes only after it was read and the empty row was written again over its reading: a
//! registration that wrote this hint finds another row than it read, and writes a new hint. A hint that went without that
//! would leave a segment in the row that nobody looks for. `verification/verus/demand_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(verus_keep_ghost)]
use {rtdb_effects::plan::contract::{Law, fewer, leads}, vstd::prelude::*};

/// One act. `H` is an empty row as it was read, and `T` the hint as it was read.
pub enum Act<H, T> {
    ReadRow,
    ReadHint,
    /// Write the empty row again over its reading. The hint was read before.
    Fence(H, T),
    /// Delete the hint that was read.
    Unhint(T),
}

/// What came of an act. `F` says why one failed.
pub enum Told<H, T, F> {
    /// The row names a segment.
    Pending,
    /// The row names none, or there is no row.
    Empty(H),
    /// The row takes no segment any more.
    Sealed,
    NoHint,
    Hint(T),
    /// The row was written again. The hint that was read before comes back.
    Fenced(T),
    /// Somebody else changed the row after it was read.
    Moved,
    /// The hint is gone, or a newer one stands.
    Unhinted,
    /// The act failed. Nothing says that it did not land.
    Failed(F),
}

pub enum Unfinished<F> {
    /// The answer belongs to another act.
    Mismatch,
    Failed(F),
}

pub enum Stage<H> {
    ReadingRow,
    /// The row was empty when it was read. `None` for a sealed one.
    ReadingHint(Option<H>),
    Fencing,
    Unhinting,
}

/// The question, waiting for the answer to one act.
pub struct DemandRun<H> {
    pub stage: Stage<H>,
}

/// Whether a segment is pending.
pub type End<F> = Result<bool, Unfinished<F>>;
pub type Turn<H, T, F> = Next<Act<H, T>, DemandRun<H>, End<F>>;

/// Only an empty open row may supply the next fence, with its original tag.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if count == 0 { Told::<H, T, F>::Empty(row) } else { Told::<H, T, F>::Pending },
))]
pub fn open_row<H, T, F>(count: usize, row: H) -> Told<H, T, F> {
    if count > 0 { Told::Pending } else { Told::Empty(row) }
}

/// Only a sampled hint carries authority to delete that exact version.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match observed {
    Some(tag) => out == Told::<H, T, F>::Hint(tag),
    None => out == Told::<H, T, F>::NoHint,
}))]
pub fn hint_step<H, T, F>(observed: Option<T>) -> Told<H, T, F> {
    match observed {
        Some(tag) => Told::Hint(tag),
        None => Told::NoHint,
    }
}

/// A lost row comparison gives no authority to remove even the old hint.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if installed { Told::<H, T, F>::Fenced(observed) } else { Told::<H, T, F>::Moved },
))]
pub fn fence_result<H, T, F>(installed: bool, observed: T) -> Told<H, T, F> {
    if !installed { Told::Moved } else { Told::Fenced(observed) }
}

#[cfg(verus_keep_ghost)]
verus! {

// The facts about the database at hand. They have no definition, so whatever is proved holds for every history.

/// The row named a segment.
pub uninterp spec fn pending() -> bool;
/// The row named no segment when it was read.
pub uninterp spec fn idle() -> bool;
/// The row takes no segment any more, for ever.
pub uninterp spec fn sealed() -> bool;
/// `row` is an empty row as it was read.
pub uninterp spec fn empty<H>(row: H) -> bool;
/// Whoever wrote `hint` stores no segment by the row that it read before.
pub uninterp spec fn outdated<T>(hint: T) -> bool;

pub open spec fn answered<H, T, F>(act: Act<H, T>, told: Told<H, T, F>) -> bool {
    match (act, told) {
        (_, Told::Failed(_)) => true,
        (Act::ReadRow, Told::Pending) => pending(),
        (Act::ReadRow, Told::Empty(row)) => idle() && empty(row),
        (Act::ReadRow, Told::Sealed) => idle() && sealed(),
        (Act::ReadHint, Told::NoHint | Told::Hint(_)) => true,
        (Act::Fence(row, asked), Told::Fenced(hint)) => hint == asked && (empty(row) ==> outdated(hint)),
        (Act::Fence(_, _), Told::Moved) => true,
        (Act::Unhint(_), Told::Unhinted) => true,
        _ => false,
    }
}

pub open spec fn asked<H, T, F>(act: Act<H, T>, stage: Stage<H>) -> Turn<H, T, F> { Next::Ask(act, DemandRun { stage }) }

pub open spec fn ended<H, T, F>(end: End<F>) -> Turn<H, T, F> { Next::Done(end) }

impl<H> DemandRun<H> {
    /// The run waits for the answer to `act`, and what `act` stands on is known.
    pub open spec fn asks<T>(self, act: Act<H, T>) -> bool {
        match (self.stage, act) {
            (Stage::ReadingRow, Act::ReadRow) => true,
            (Stage::ReadingHint(Some(row)), Act::ReadHint) => idle() && empty(row),
            (Stage::ReadingHint(None), Act::ReadHint) => idle() && sealed(),
            (Stage::Fencing, Act::Fence(row, _)) => idle() && empty(row),
            (Stage::Unhinting, Act::Unhint(hint)) => idle() && (outdated(hint) || sealed()),
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (0, match self.stage {
            Stage::ReadingRow => 3,
            Stage::ReadingHint(_) => 2,
            Stage::Fencing => 1,
            Stage::Unhinting => 0,
        })
    }
}

impl<H, T, F> Law<Act<H, T>, Told<H, T, F>, End<F>> for DemandRun<H> {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Act<H, T>) -> bool { self.asks(request) }

    open spec fn answers(request: Act<H, T>, answer: Told<H, T, F>) -> bool { answered(request, answer) }

    open spec fn meets(goal: (), end: End<F>) -> bool {
        match end {
            Ok(due) => if due { pending() } else { idle() },
            Err(_) => true,
        }
    }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        leads::<Act<H, T>, Told<H, T, F>, End<F>, DemandRun<H>>(out, ()),
        out == asked::<H, T, F>(Act::ReadRow, Stage::ReadingRow),
))]
pub fn begin<H, T, F>() -> Turn<H, T, F> {
    Next::Ask(Act::ReadRow, DemandRun { stage: Stage::ReadingRow })
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<H> DemandRun<H> {
    /// The next act after `told`, or the end.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            forall|act: Act<H, T>| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<Act<H, T>, Told<H, T, F>, End<F>, DemandRun<H>>(out, ()),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            match (self.stage, told) {
                (Stage::ReadingRow, Told::Pending) => out == ended::<H, T, F>(Ok(true)),
                (Stage::ReadingRow, Told::Empty(row)) => out == asked::<H, T, F>(Act::ReadHint, Stage::ReadingHint(Some(row))),
                (Stage::ReadingRow, Told::Sealed) => out == asked::<H, T, F>(Act::ReadHint, Stage::ReadingHint(None)),
                (Stage::ReadingHint(_), Told::NoHint) => out == ended::<H, T, F>(Ok(false)),
                (Stage::ReadingHint(Some(row)), Told::Hint(hint)) =>
                    out == asked::<H, T, F>(Act::Fence(row, hint), Stage::Fencing),
                (Stage::ReadingHint(None), Told::Hint(hint)) => out == asked::<H, T, F>(Act::Unhint(hint), Stage::Unhinting),
                (Stage::Fencing, Told::Fenced(hint)) => out == asked::<H, T, F>(Act::Unhint(hint), Stage::Unhinting),
                (Stage::Fencing, Told::Moved) => out == ended::<H, T, F>(Ok(false)),
                (Stage::Unhinting, Told::Unhinted) => out == ended::<H, T, F>(Ok(false)),
                (_, Told::Failed(why)) => out == ended::<H, T, F>(Err(Unfinished::Failed(why))),
                _ => out == ended::<H, T, F>(Err(Unfinished::Mismatch)),
            },
    ))]
    pub fn on<T, F>(self, told: Told<H, T, F>) -> Turn<H, T, F> {
        match (self.stage, told) {
            (Stage::ReadingRow, Told::Pending) => Next::Done(Ok(true)),
            (Stage::ReadingRow, Told::Empty(row)) =>
                Next::Ask(Act::ReadHint, DemandRun { stage: Stage::ReadingHint(Some(row)) }),
            (Stage::ReadingRow, Told::Sealed) => Next::Ask(Act::ReadHint, DemandRun { stage: Stage::ReadingHint(None) }),
            (Stage::ReadingHint(_), Told::NoHint) => Next::Done(Ok(false)),
            (Stage::ReadingHint(Some(row)), Told::Hint(hint)) =>
                Next::Ask(Act::Fence(row, hint), DemandRun { stage: Stage::Fencing }),
            // Sealed is for ever, so no registration can follow this hint.
            (Stage::ReadingHint(None), Told::Hint(hint)) => Next::Ask(Act::Unhint(hint), DemandRun { stage: Stage::Unhinting }),
            (Stage::Fencing, Told::Fenced(hint)) => Next::Ask(Act::Unhint(hint), DemandRun { stage: Stage::Unhinting }),
            // The hint stays for whoever moved the row, and the next pass reads both again.
            (Stage::Fencing, Told::Moved) => Next::Done(Ok(false)),
            (Stage::Unhinting, Told::Unhinted) => Next::Done(Ok(false)),
            (_, Told::Failed(why)) => Next::Done(Err(Unfinished::Failed(why))),
            (_, _) => Next::Done(Err(Unfinished::Mismatch)),
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<H, T, F> Plan<Act<H, T>, Told<H, T, F>, End<F>> for DemandRun<H> {
    fn step(self, answer: Told<H, T, F>) -> Turn<H, T, F> {
        self.on(answer)
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::{Told, hint_step};

    #[test]
    fn only_the_sampled_hint_passes_its_tag_to_the_plan() {
        assert!(matches!(hint_step::<(), u8, ()>(None), Told::NoHint));
        assert!(matches!(hint_step::<(), _, ()>(Some(17)), Told::Hint(17)));
    }
}
