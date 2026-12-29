//! The acts that clear a quarantine, without their I/O.
//!
//! The log is taken from the quarantined writer and read back to its end first. The standing is written twice at most: the
//! verified bound, and the clearance over the very revision that states the bound, so an incident that came between is never
//! cleared with it. A write that failed can still have landed. No other act follows it, and the next caller goes on from the
//! standing that it finds.
//! `verification/verus/clear_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan, contract::Law};
#[cfg(all(verus_keep_ghost, cell_model))]
use {rtdb_effects::plan::contract::{fewer, leads}, vstd::prelude::*};

/// One act of a clearance. `through` is the position up to which the log was read back.
#[derive(Clone, Copy)]
pub enum Act {
    /// Take the log from the quarantined writer and read it back to its end.
    Bound { at: u64 },
    /// Write the verified bound into the mark, over the head of version `over`.
    Verify { over: u64, through: u64 },
    /// Take the mark off the head of version `over`.
    Clear { over: u64, through: u64 },
    /// Ask for a writer and seat it.
    Wake,
}

/// What came of an act. `F` says why one failed.
pub enum Told<F> {
    /// The log is good up to `through`, its end. `recorded`: the head of the question already says so.
    Bounded { through: u64, recorded: bool },
    Verified { version: u64 },
    /// The mark is gone. A `suspended` database holds no writer, and its Resume seats one.
    Cleared { suspended: bool },
    Woken,
    /// The act failed. Nothing says that it did not land.
    Failed(F),
}

pub enum Unfinished<F> {
    /// The answer belongs to another act.
    Unsettled,
    Failed(F),
}

#[derive(Clone, Copy)]
pub enum Stage {
    Bounding { at: u64 },
    Verifying { through: u64 },
    Clearing,
    Waking,
}

/// A clearance that waits for the answer to one act.
#[derive(Clone, Copy)]
pub struct ClearRun {
    pub stage: Stage,
}

pub type Turn<F> = Next<Act, ClearRun, Result<(), Unfinished<F>>>;

#[cfg(all(verus_keep_ghost, cell_model))]
verus! {

// The facts about the database and its one incident. They have no definition, so whatever is proved holds for every history.

/// The log was taken from the writer of the incident and read back without a fault through this position, its end.
pub uninterp spec fn bounded(through: u64) -> bool;
/// The head of `version` marks the incident as verified through `through`.
pub uninterp spec fn recorded(version: u64, through: u64) -> bool;
/// The head took the clearance of the incident.
pub uninterp spec fn cleared() -> bool;

pub open spec fn answered<F>(act: Act, told: Told<F>) -> bool {
    match (act, told) {
        (_, Told::Failed(_)) => true,
        (Act::Bound { at }, Told::Bounded { through, recorded: standing }) =>
            bounded(through) && (standing ==> recorded(at, through)),
        (Act::Verify { through, .. }, Told::Verified { version }) => recorded(version, through),
        (Act::Clear { .. }, Told::Cleared { .. }) => cleared(),
        (Act::Wake, Told::Woken) => true,
        _ => false,
    }
}

pub open spec fn next<F>(act: Act, stage: Stage) -> Turn<F> { Next::Ask(act, ClearRun { stage }) }

pub open spec fn stops<F>(out: Turn<F>) -> bool { out matches Next::Done(Err(_)) }

impl ClearRun {
    /// The run waits for the answer to `act`, and what `act` stands on is known.
    pub open spec fn asks(self, act: Act) -> bool {
        match (self.stage, act) {
            (Stage::Bounding { at: read }, Act::Bound { at }) => at == read,
            (Stage::Verifying { through: bound }, Act::Verify { through, .. }) => through == bound && bounded(through),
            (Stage::Clearing, Act::Clear { over, through }) => bounded(through) && recorded(over, through),
            (Stage::Waking, Act::Wake) => cleared(),
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (0, match self.stage {
            Stage::Bounding { .. } => 3,
            Stage::Verifying { .. } => 2,
            Stage::Clearing => 1,
            Stage::Waking => 0,
        })
    }
}

impl<F> Law<Act, Told<F>, Result<(), Unfinished<F>>> for ClearRun {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Act) -> bool { self.asks(request) }

    open spec fn answers(request: Act, answer: Told<F>) -> bool { answered(request, answer) }

    /// An operator is told that the quarantine is cleared only once the head took the clearance.
    open spec fn meets(goal: (), end: Result<(), Unfinished<F>>) -> bool { end is Ok ==> cleared() }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

/// Clears the incident that the head of version `at` marks.
#[cfg_attr(all(verus_keep_ghost, cell_model), verus_spec(out =>
    ensures
        leads::<Act, Told<F>, Result<(), Unfinished<F>>, ClearRun>(out, ()),
        out == next::<F>(Act::Bound { at }, Stage::Bounding { at }),
))]
pub fn begin<F>(at: u64) -> Turn<F> {
    Next::Ask(Act::Bound { at }, ClearRun { stage: Stage::Bounding { at } })
}

#[cfg_attr(all(verus_keep_ghost, cell_model), verus_verify)]
impl ClearRun {
    /// The next act after `told`, or the end.
    #[cfg_attr(all(verus_keep_ghost, cell_model), verus_spec(out =>
        ensures
            forall|act: Act| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<Act, Told<F>, Result<(), Unfinished<F>>, ClearRun>(out, ()),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            // Nothing follows a failure, so a write without an answer is never sent again by this run.
            told is Failed ==> stops(out),
            match (self.stage, told) {
                (Stage::Bounding { at }, Told::Bounded { through, recorded }) => if recorded {
                    out == next::<F>(Act::Clear { over: at, through }, Stage::Clearing)
                } else {
                    out == next::<F>(Act::Verify { over: at, through }, Stage::Verifying { through })
                },
                (Stage::Verifying { through }, Told::Verified { version }) =>
                    out == next::<F>(Act::Clear { over: version, through }, Stage::Clearing),
                (Stage::Clearing, Told::Cleared { suspended }) => if suspended {
                    out == Next::<Act, ClearRun, Result<(), Unfinished<F>>>::Done(Ok(()))
                } else {
                    out == next::<F>(Act::Wake, Stage::Waking)
                },
                (Stage::Waking, Told::Woken) => out == Next::<Act, ClearRun, Result<(), Unfinished<F>>>::Done(Ok(())),
                _ => stops(out),
            },
    ))]
    pub fn on<F>(self, told: Told<F>) -> Turn<F> {
        match (self.stage, told) {
            // An earlier clearance that stopped had verified the bound.
            (Stage::Bounding { at }, Told::Bounded { through, recorded: true }) =>
                Next::Ask(Act::Clear { over: at, through }, ClearRun { stage: Stage::Clearing }),
            (Stage::Bounding { at }, Told::Bounded { through, recorded: false }) =>
                Next::Ask(Act::Verify { over: at, through }, ClearRun { stage: Stage::Verifying { through } }),
            (Stage::Verifying { through }, Told::Verified { version }) =>
                Next::Ask(Act::Clear { over: version, through }, ClearRun { stage: Stage::Clearing }),
            (Stage::Clearing, Told::Cleared { suspended }) => if suspended {
                Next::Done(Ok(()))
            } else {
                Next::Ask(Act::Wake, ClearRun { stage: Stage::Waking })
            },
            (Stage::Waking, Told::Woken) => Next::Done(Ok(())),
            (_, Told::Failed(why)) => Next::Done(Err(Unfinished::Failed(why))),
            (_, _) => Next::Done(Err(Unfinished::Unsettled)),
        }
    }
}

#[cfg(not(verus_keep_ghost))]
impl<F> Law<Act, Told<F>, Result<(), Unfinished<F>>> for ClearRun {}

#[cfg(all(verus_keep_ghost, not(cell_model)))]
#[verifier::external]
mod external_law {
    use super::{Act, ClearRun, Law, Told, Unfinished};
    use vstd::prelude::*;
    verus! {
        #[verifier::external]
        impl<F> Law<Act, Told<F>, Result<(), Unfinished<F>>> for ClearRun {
            type Goal = ();
            open spec fn goal(&self) -> () { () }
            open spec fn awaits(&self, _request: Act) -> bool { false }
            open spec fn answers(_request: Act, _answer: Told<F>) -> bool { false }
            open spec fn meets(_goal: (), _end: Result<(), Unfinished<F>>) -> bool { false }
            open spec fn left(&self) -> (nat, nat) { (0, 0) }
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, cell_model), verus_verify)]
impl<F> Plan<Act, Told<F>, Result<(), Unfinished<F>>> for ClearRun {
    fn step(self, answer: Told<F>) -> Turn<F> {
        self.on(answer)
    }
}
