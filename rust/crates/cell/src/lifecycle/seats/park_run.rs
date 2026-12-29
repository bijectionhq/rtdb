//! The acts of one park, without their I/O.
//!
//! A park stops the writer, which cuts a root at the end of its log and parks the log on it. Then the record takes the end. The
//! writer that parked gives its seat up before anybody hears how the park ended.
//! `verification/verus/park_run` mounts this file. `tenure` says which writer a controlled park may still act on.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan, contract::Law};
#[cfg(all(verus_keep_ghost, cell_model))]
use {rtdb_effects::plan::contract::{fewer, leads}, vstd::prelude::*};

/// One act of a park. `P` is a writer that is ready to park, `C` the end at which it parked its log and `D` that end on record.
pub enum Act<P, C, D> {
    /// Read the database, and whether the writer that is held may park.
    Prepare,
    /// Stop the writer and park its log.
    Cut(P),
    /// Keep the receipt of the end, and record the end.
    Record(C),
    /// Give this node's seat up.
    Release,
    /// Report what the parked database owes.
    Report(D),
}

/// What came of an act. `F` says why one failed.
pub enum Told<P, C, D, F> {
    Ready(P),
    /// The database left the writer that is held.
    Left(F),
    Cut(C),
    /// The log was not parked, or nothing says whether it was. `serves`: the writer still has its seat.
    Uncut { why: F, serves: bool },
    Recorded(D),
    /// The log is parked, and the record does not say so.
    Unrecorded(F),
    Released,
    Reported(D),
    Failed(F),
}

pub enum Unfinished<F> {
    /// The answer belongs to another act.
    Unsettled,
    Failed(F),
}

pub enum Stage<D, F> {
    Preparing,
    Cutting,
    Recording,
    /// The seat is given up, and then the park ends so.
    Leaving(Result<D, F>),
    Reporting,
}

pub struct ParkRun<D, F> {
    pub stage: Stage<D, F>,
}

pub type Turn<P, C, D, F> = Next<Act<P, C, D>, ParkRun<D, F>, Result<D, Unfinished<F>>>;

#[cfg(all(verus_keep_ghost, cell_model))]
verus! {

// The facts about the database at hand. They have no definition, so whatever is proved holds for every history.

/// `writer` may park for what the park was asked for.
pub uninterp spec fn may_park<P>(writer: P) -> bool;
/// The log is parked at `end`.
pub uninterp spec fn parked<C>(end: C) -> bool;
/// The record names the end of the parked log.
pub uninterp spec fn on_record<D>(end: D) -> bool;
/// This node holds no writer.
pub uninterp spec fn vacant() -> bool;
/// What the database owes at its end is reported.
pub uninterp spec fn reported<D>(end: D) -> bool;

pub open spec fn answered<P, C, D, F>(act: Act<P, C, D>, told: Told<P, C, D, F>) -> bool {
    match (act, told) {
        (_, Told::Failed(_)) => true,
        (Act::Prepare, Told::Ready(writer)) => may_park(writer),
        (Act::Prepare, Told::Left(_)) => true,
        (Act::Cut(_), Told::Cut(end)) => parked(end),
        (Act::Cut(_), Told::Uncut { .. }) => true,
        (Act::Record(_), Told::Recorded(end)) => on_record(end),
        (Act::Record(_), Told::Unrecorded(_)) => true,
        (Act::Release, Told::Released) => vacant(),
        (Act::Report(asked), Told::Reported(end)) => (on_record(asked) ==> on_record(end)) && reported(end),
        _ => false,
    }
}

pub open spec fn ends<P, C, D, F>(end: Result<D, Unfinished<F>>) -> Turn<P, C, D, F> { Next::Done(end) }

pub open spec fn goes<P, C, D, F>(act: Act<P, C, D>, stage: Stage<D, F>) -> Turn<P, C, D, F> {
    Next::Ask(act, ParkRun { stage })
}

impl<D, F> ParkRun<D, F> {
    pub open spec fn follows<P, C>(self, told: Told<P, C, D, F>) -> Turn<P, C, D, F> {
        match (self.stage, told) {
            (_, Told::Failed(why)) => ends(Err(Unfinished::Failed(why))),
            (Stage::Preparing, Told::Ready(writer)) => goes(Act::Cut(writer), Stage::Cutting),
            (Stage::Preparing, Told::Left(why)) => goes(Act::Release, Stage::Leaving(Err(why))),
            (Stage::Cutting, Told::Cut(end)) => goes(Act::Record(end), Stage::Recording),
            (Stage::Cutting, Told::Uncut { why, serves }) =>
                if serves { ends(Err(Unfinished::Failed(why))) } else { goes(Act::Release, Stage::Leaving(Err(why))) },
            (Stage::Recording, Told::Recorded(end)) => goes(Act::Release, Stage::Leaving(Ok(end))),
            (Stage::Recording, Told::Unrecorded(why)) => goes(Act::Release, Stage::Leaving(Err(why))),
            (Stage::Leaving(Ok(end)), Told::Released) => goes(Act::Report(end), Stage::Reporting),
            (Stage::Leaving(Err(why)), Told::Released) => ends(Err(Unfinished::Failed(why))),
            (Stage::Reporting, Told::Reported(end)) => ends(Ok(end)),
            _ => ends(Err(Unfinished::Unsettled)),
        }
    }

    /// The run waits for the answer to `act`, and what `act` stands on is known.
    pub open spec fn asks<P, C>(self, act: Act<P, C, D>) -> bool {
        match (self.stage, act) {
            (Stage::Preparing, Act::Prepare) => true,
            (Stage::Cutting, Act::Cut(writer)) => may_park(writer),
            (Stage::Recording, Act::Record(end)) => parked(end),
            (Stage::Leaving(left), Act::Release) => left matches Ok(end) ==> on_record(end),
            (Stage::Reporting, Act::Report(end)) => on_record(end) && vacant(),
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (0, match self.stage {
            Stage::Preparing => 5,
            Stage::Cutting => 4,
            Stage::Recording => 3,
            Stage::Leaving(_) => 2,
            Stage::Reporting => 1,
        })
    }
}

impl<P, C, D, F> Law<Act<P, C, D>, Told<P, C, D, F>, Result<D, Unfinished<F>>> for ParkRun<D, F> {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Act<P, C, D>) -> bool { self.asks(request) }

    open spec fn answers(request: Act<P, C, D>, answer: Told<P, C, D, F>) -> bool { answered(request, answer) }

    /// A caller hears of a park only once its end is on record, what it owes is reported and the seat is given up.
    open spec fn meets(goal: (), end: Result<D, Unfinished<F>>) -> bool {
        end matches Ok(end) ==> on_record(end) && reported(end) && vacant()
    }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

#[cfg_attr(all(verus_keep_ghost, cell_model), verus_spec(out =>
    ensures
        leads::<Act<P, C, D>, Told<P, C, D, F>, Result<D, Unfinished<F>>, ParkRun<D, F>>(out, ()),
        out == goes::<P, C, D, F>(Act::Prepare, Stage::Preparing),
))]
pub fn begin<P, C, D, F>() -> Turn<P, C, D, F> {
    Next::Ask(Act::Prepare, ParkRun { stage: Stage::Preparing })
}

#[cfg_attr(all(verus_keep_ghost, cell_model), verus_spec(out => ensures out == goes::<P, C, D, F>(act, stage)))]
fn go<P, C, D, F>(act: Act<P, C, D>, stage: Stage<D, F>) -> Turn<P, C, D, F> {
    Next::Ask(act, ParkRun { stage })
}

#[cfg_attr(all(verus_keep_ghost, cell_model), verus_verify)]
impl<D, F> ParkRun<D, F> {
    /// The next act after `told`, or the end.
    #[cfg_attr(all(verus_keep_ghost, cell_model), verus_spec(out =>
        ensures
            forall|act: Act<P, C, D>| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<Act<P, C, D>, Told<P, C, D, F>, Result<D, Unfinished<F>>, ParkRun<D, F>>(out, ()),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            out == self.follows(told),
    ))]
    pub fn on<P, C>(self, told: Told<P, C, D, F>) -> Turn<P, C, D, F> {
        match (self.stage, told) {
            (_, Told::Failed(why)) => Next::Done(Err(Unfinished::Failed(why))),
            (Stage::Preparing, Told::Ready(writer)) => go(Act::Cut(writer), Stage::Cutting),
            (Stage::Preparing, Told::Left(why)) => go(Act::Release, Stage::Leaving(Err(why))),
            (Stage::Cutting, Told::Cut(end)) => go(Act::Record(end), Stage::Recording),
            // A writer that refused before it sent anything goes on, and the park can be asked for again.
            (Stage::Cutting, Told::Uncut { why, serves }) => if serves {
                Next::Done(Err(Unfinished::Failed(why)))
            } else {
                go(Act::Release, Stage::Leaving(Err(why)))
            },
            (Stage::Recording, Told::Recorded(end)) => go(Act::Release, Stage::Leaving(Ok(end))),
            // The log is parked. The next act on the database reads that, and goes on from there.
            (Stage::Recording, Told::Unrecorded(why)) => go(Act::Release, Stage::Leaving(Err(why))),
            (Stage::Leaving(Ok(end)), Told::Released) => go(Act::Report(end), Stage::Reporting),
            (Stage::Leaving(Err(why)), Told::Released) => Next::Done(Err(Unfinished::Failed(why))),
            (Stage::Reporting, Told::Reported(end)) => Next::Done(Ok(end)),
            _ => Next::Done(Err(Unfinished::Unsettled)),
        }
    }
}

#[cfg(not(verus_keep_ghost))]
impl<P, C, D, F> Law<Act<P, C, D>, Told<P, C, D, F>, Result<D, Unfinished<F>>> for ParkRun<D, F> {}

#[cfg(all(verus_keep_ghost, not(cell_model)))]
#[verifier::external]
mod external_law {
    use super::{Act, Law, ParkRun, Told, Unfinished};
    use vstd::prelude::*;
    verus! {
        #[verifier::external]
        impl<P, C, D, F> Law<Act<P, C, D>, Told<P, C, D, F>, Result<D, Unfinished<F>>> for ParkRun<D, F> {
            type Goal = ();
            open spec fn goal(&self) -> () { () }
            open spec fn awaits(&self, _request: Act<P, C, D>) -> bool { false }
            open spec fn answers(_request: Act<P, C, D>, _answer: Told<P, C, D, F>) -> bool { false }
            open spec fn meets(_goal: (), _end: Result<D, Unfinished<F>>) -> bool { false }
            open spec fn left(&self) -> (nat, nat) { (0, 0) }
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, cell_model), verus_verify)]
impl<P, C, D, F> Plan<Act<P, C, D>, Told<P, C, D, F>, Result<D, Unfinished<F>>> for ParkRun<D, F> {
    fn step(self, answer: Told<P, C, D, F>) -> Turn<P, C, D, F> {
        self.on(answer)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    type Run = Next<Act<(), u8, u8>, ParkRun<u8, &'static str>, Result<u8, Unfinished<&'static str>>>;

    fn on(turn: Run, told: Told<(), u8, u8, &'static str>) -> Run {
        let Next::Ask(_, run) = turn else { panic!("the park ended") };
        run.on(told)
    }

    #[test]
    fn a_park_whose_end_is_not_on_record_gives_its_seat_up_and_says_why() {
        let recording = on(on(begin(), Told::Ready(())), Told::Cut(7));
        assert!(matches!(recording, Next::Ask(Act::Record(7), _)));
        let leaving = on(recording, Told::Unrecorded("moved"));
        assert!(matches!(leaving, Next::Ask(Act::Release, _)));
        assert!(matches!(on(leaving, Told::Released), Next::Done(Err(Unfinished::Failed("moved")))));
    }

    #[test]
    fn only_a_writer_that_still_serves_keeps_its_seat_after_a_refused_park() {
        let cutting = || on(begin(), Told::Ready(()));
        assert!(matches!(on(cutting(), Told::Uncut { why: "later", serves: true }), Next::Done(Err(Unfinished::Failed("later")))));
        assert!(matches!(on(cutting(), Told::Uncut { why: "unknown", serves: false }), Next::Ask(Act::Release, _)));
    }
}
