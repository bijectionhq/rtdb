//! What a park leaves on this node and on record, over every sequence of answers that it can hear.
//!
//! What the writer cuts is in the writer's own areas, and what parking a log does is Logkeeper's.

use crate::{contract::Next, park_run::*};
use vstd::prelude::*;

verus! {

pub type Request = Act<(), (), ()>;
pub type Answer = Told<(), (), (), ()>;
pub type Run = ParkRun<(), ()>;

/// What a park has heard.
pub ghost struct Heard {
    /// A writer of this node has the seat.
    pub held: bool,
    pub parked: bool,
    /// The record names the end of the parked log.
    pub recorded: bool,
    pub reported: bool,
}

pub open spec fn held() -> Heard {
    Heard { held: true, parked: false, recorded: false, reported: false }
}

pub open spec fn hears(heard: Heard, told: Answer) -> Heard {
    match told {
        Told::Cut(_) => Heard { parked: true, ..heard },
        Told::Recorded(_) => Heard { recorded: true, ..heard },
        Told::Released => Heard { held: false, ..heard },
        Told::Reported(_) => Heard { reported: true, ..heard },
        _ => heard,
    }
}

/// What a park may ask for.
pub open spec fn may_ask(act: Request, heard: Heard) -> bool {
    match act {
        Act::Cut(_) => heard.held && !heard.parked,
        Act::Record(_) => heard.parked && !heard.recorded,
        Act::Report(_) => !heard.held && heard.parked && heard.recorded,
        _ => true,
    }
}

/// The stage says what was heard, and which act it waits for.
pub open spec fn sound(run: Run, act: Request, heard: Heard) -> bool {
    match (run.stage, act) {
        (Stage::Preparing, Act::Prepare) | (Stage::Cutting, Act::Cut(_)) => heard.held && !heard.parked && !heard.recorded,
        (Stage::Recording, Act::Record(_)) => heard.parked && !heard.recorded,
        (Stage::Leaving(left), Act::Release) => left is Ok ==> heard.parked && heard.recorded,
        (Stage::Reporting, Act::Report(_)) => !heard.held && heard.parked && heard.recorded,
        _ => false,
    }
}

/// What a caller may take from the end of a park.
pub open spec fn may_end(end: Result<(), Unfinished<()>>, heard: Heard) -> bool {
    end is Ok ==> !heard.held && heard.parked && heard.recorded && heard.reported
}

/// **A park reports only an end on record.** Whatever it hears and in whatever order, it stops only a writer that it holds, it
/// records only the end of a log that is parked, and it reports only after that end is on record and this node gave its seat
/// up. A park that ends well did all of it.
pub fn a_park_reports_only_an_end_on_record(answers: Vec<Answer>) -> (out: (Option<Request>, Ghost<Heard>))
    ensures out.0 matches Some(act) ==> may_ask(act, out.1@),
{
    let mut answers = answers;
    let ghost mut heard = held();
    let mut turn: Turn<(), (), (), ()> = begin();
    loop
        invariant
            match turn {
                Next::Ask(act, run) => sound(run, act, heard) && may_ask(act, heard),
                Next::Done(end) => may_end(end, heard),
            },
        decreases answers@.len(),
    {
        match turn {
            Next::Ask(act, run) => match answers.pop() {
                None => return (Some(act), Ghost(heard)),
                Some(told) => {
                    proof { heard = hears(heard, told); }
                    turn = run.on(told);
                }
            },
            Next::Done(_) => return (None, Ghost(heard)),
        }
    }
}

/// **A writer that no longer serves gives its seat up**, whether or not its log was parked.
fn an_unserved_writer_is_released<P, C, D, F>(why: F) -> (out: Turn<P, C, D, F>)
    ensures out == goes::<P, C, D, F>(Act::Release, Stage::Leaving(Err(why))),
{
    let run: ParkRun<D, F> = ParkRun { stage: Stage::Cutting };
    run.on(Told::Uncut { why, serves: false })
}

/// **A writer that still serves keeps its seat**, so its caller can ask for the park again.
fn a_writer_that_still_serves_keeps_its_seat<P, C, D, F>(why: F) -> (out: Turn<P, C, D, F>)
    ensures out == ends::<P, C, D, F>(Err(Unfinished::Failed(why))),
{
    let run: ParkRun<D, F> = ParkRun { stage: Stage::Cutting };
    run.on(Told::Uncut { why, serves: true })
}

/// **A writer that parked its log gives its seat up also where the record does not say so.**
fn an_unrecorded_end_is_released<P, C, D, F>(why: F) -> (out: Turn<P, C, D, F>)
    ensures out == goes::<P, C, D, F>(Act::Release, Stage::Leaving(Err(why))),
{
    let run: ParkRun<D, F> = ParkRun { stage: Stage::Recording };
    run.on(Told::Unrecorded(why))
}

/// **The failure is told as it came**, once the seat is given up.
fn a_failure_is_told_as_it_came<P, C, D, F>(why: F) -> (out: Turn<P, C, D, F>)
    ensures out == ends::<P, C, D, F>(Err(Unfinished::Failed(why))),
{
    let run: ParkRun<D, F> = ParkRun { stage: Stage::Leaving(Err(why)) };
    run.on(Told::Released)
}

}
