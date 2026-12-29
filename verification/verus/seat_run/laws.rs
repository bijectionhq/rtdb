//! What a seat takes and what it leaves on this node, over every sequence of answers that it can hear.
//!
//! Which writer a seat may replace and which epoch it may open is in `seat_ownership`. That the log fences the writer before,
//! and gives each opening an epoch of its own, is Logkeeper's.

use crate::{contract::Next, seat_run::*};
use vstd::prelude::*;

verus! {

pub type Request = Act<(), (), (), (), ()>;
pub type Answer = Told<(), (), (), (), (), (), (), ()>;
pub type Run = SeatRun<(), ()>;
pub type Asked = Turn<(), (), (), (), (), (), (), ()>;

/// What a seat has heard.
pub ghost struct Heard {
    /// This node holds no writer.
    pub vacant: bool,
    /// The database that was read is the one that the seat was decided on, and nothing stands against a takeover.
    pub judged: bool,
    /// What a writer opens from was read for that database.
    pub looked: bool,
    /// This seat took the log.
    pub taken: bool,
    /// A writer is open that no seat has.
    pub open: bool,
    /// The record names a writer that this node holds.
    pub here: bool,
    /// The fault that the replay met is owed.
    pub owed: bool,
}

pub open spec fn nothing() -> Heard {
    Heard { vacant: false, judged: false, looked: false, taken: false, open: false, here: false, owed: false }
}

pub open spec fn good(expected: u64, found: Found<(), ()>) -> bool {
    found.version == expected && !found.ended && found.lost is None && found.over is Ok
}

pub open spec fn hears(expected: u64, heard: Heard, told: Answer) -> Heard {
    match told {
        Told::Vacant | Told::Released => Heard { vacant: true, ..heard },
        Told::Named(_) => Heard { here: true, ..heard },
        Told::Read(_, found) => Heard { judged: good(expected, found), looked: false, ..heard },
        Told::Looked(_) => Heard { looked: true, ..heard },
        // What was judged is spent on the takeover.
        Told::Taken(_) => Heard { taken: true, judged: false, looked: false, ..heard },
        Told::Opened(_) => Heard { open: true, ..heard },
        Told::Faulted(_) => Heard { owed: true, ..heard },
        Told::Seated(_) => Heard { open: false, vacant: false, here: true, ..heard },
        Told::Closed => Heard { open: false, ..heard },
        _ => heard,
    }
}

/// What a seat may ask for.
pub open spec fn may_ask(act: Request, heard: Heard) -> bool {
    match act {
        Act::Take { .. } => heard.vacant && heard.judged && heard.looked && !heard.open,
        Act::Open(_) => heard.vacant && heard.taken && !heard.open,
        Act::Seat(_) => heard.vacant && heard.open,
        Act::Close(_) => heard.open,
        _ => true,
    }
}

/// The stage says what was heard, and which act it waits for.
pub open spec fn sound(run: Run, act: Request, heard: Heard) -> bool {
    match (run.stage, act) {
        (Stage::Holding, Act::Hold) | (Stage::Releasing, Act::Release) => !heard.open,
        (Stage::Reading, Act::Read) => heard.vacant && !heard.open,
        (Stage::Looking(_), Act::Look(_)) => heard.vacant && heard.judged && !heard.open,
        (Stage::Taking, Act::Take { .. }) => heard.vacant && heard.judged && heard.looked && !heard.open,
        (Stage::Opening, Act::Open(_)) => heard.vacant && heard.taken && !heard.open,
        (Stage::Seating, Act::Seat(_)) => heard.vacant && heard.open,
        (Stage::Closing(_), Act::Close(_)) => heard.open,
        _ => false,
    }
}

/// A seat that ends well leaves no writer open beside the seat, and names one only where this node holds it.
pub open spec fn may_end(end: Result<End<(), ()>, Unfinished<()>>, heard: Heard) -> bool {
    match end {
        Ok(End::Seated(_)) => heard.here && !heard.open,
        Ok(End::Faulted(_)) => heard.owed && !heard.open,
        Err(_) => true,
    }
}

/// Whether the next act takes the log.
pub open spec fn takes(turn: Asked) -> nat {
    match turn { Next::Ask(Act::Take { .. }, _) => 1, _ => 0 }
}

/// Whether the takeover is still to come.
pub open spec fn before_the_takeover(turn: Asked) -> bool {
    match turn { Next::Ask(Act::Hold | Act::Release | Act::Read | Act::Look(_), _) => true, _ => false }
}

/// **A seat takes the log once, over the database that it judged.** Whatever it hears and in whatever order, it takes the log
/// only when this node holds no writer, nothing stands against the database that it read, and what a writer opens from was read
/// for that database. It never takes it a second time. It opens only on the log that it took. A seat that ends well leaves no
/// writer open beside the seat, and says that this node writes only where it holds the writer.
pub fn a_seat_takes_the_log_once_over_the_database_that_it_judged(
    answers: Vec<Answer>, expected: u64,
) -> (out: (Option<Request>, Ghost<Heard>, Ghost<nat>))
    ensures
        out.0 matches Some(act) ==> may_ask(act, out.1@),
        out.2@ <= 1,
{
    let mut answers = answers;
    let ghost mut heard = nothing();
    let ghost mut taken: nat = 0;
    let mut turn: Asked = begin(expected);
    loop
        invariant
            taken <= 1,
            before_the_takeover(turn) ==> taken == 0,
            match turn {
                Next::Ask(act, run) => run.expected == expected && sound(run, act, heard) && may_ask(act, heard),
                Next::Done(end) => may_end(end, heard),
            },
        decreases answers@.len(),
    {
        match turn {
            Next::Ask(act, run) => match answers.pop() {
                None => return (Some(act), Ghost(heard), Ghost(taken)),
                Some(told) => {
                    proof { heard = hears(expected, heard, told); }
                    turn = run.on(told);
                    proof { taken = (taken + takes(turn)) as nat; }
                }
            },
            Next::Done(_) => return (None, Ghost(heard), Ghost(taken)),
        }
    }
}

/// **A log that this seat took outside the standing seats nobody.** No writer opens on it, and the caller hears the epoch.
fn a_log_outside_the_standing_seats_nobody<H, P, L, V, S, A, R, F>(
    expected: u64, epoch: u64,
) -> (out: Turn<H, P, L, V, S, A, R, F>)
    ensures out == ends::<H, P, L, V, S, A, R, F>(Err(Unfinished::Outside(epoch))),
{
    let run: SeatRun<P, F> = SeatRun { expected, stage: Stage::Taking };
    run.on(Told::Outside(epoch))
}

/// **A writer that the record did not name is closed**, and then the caller hears why the record refused it.
fn an_unseated_writer_is_closed<H, P, L, V, S, A, R, F>(
    expected: u64, writer: S, why: F,
) -> (out: Turn<H, P, L, V, S, A, R, F>)
    ensures out == goes::<H, P, L, V, S, A, R, F>(expected, Act::Close(writer), Stage::Closing(why)),
{
    let run: SeatRun<P, F> = SeatRun { expected, stage: Stage::Seating };
    run.on(Told::Refused(writer, why))
}

fn a_closed_writer_is_told<H, P, L, V, S, A, R, F>(expected: u64, why: F) -> (out: Turn<H, P, L, V, S, A, R, F>)
    ensures out == ends::<H, P, L, V, S, A, R, F>(Err(Unfinished::Failed(why))),
{
    let run: SeatRun<P, F> = SeatRun { expected, stage: Stage::Closing(why) };
    run.on(Told::Closed)
}

}
