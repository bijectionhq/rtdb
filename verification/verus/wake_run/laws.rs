//! What a wake writes and what it answers, over every sequence of answers that it can hear.
//!
//! Which head a wake may seal over is in `wake_step` and `seat_ownership`, and what the seal does is Logkeeper's.

use crate::{contract::Next, wake_run::*};
use vstd::prelude::*;

verus! {

pub type Request = Act<(), (), (), (), ()>;
pub type Answer = Told<(), (), (), (), (), (), ()>;
pub type Run = WakeRun<(), ()>;

/// What a wake has heard.
pub ghost struct Heard {
    /// The head allowed a seat when it was last read.
    pub open: bool,
    /// The standing behind that head had no pending Resume.
    pub admitted: bool,
    /// A seat of this wake landed, and its report has not.
    pub unreported: bool,
    /// This node holds a writer whose seat is reported.
    pub here: bool,
}

pub open spec fn nothing() -> Heard { Heard { open: false, admitted: false, unreported: false, here: false } }

pub open spec fn hears(heard: Heard, told: Answer) -> Heard {
    match told {
        Told::Head(looked) => Heard { open: looked is Open, admitted: false, ..heard },
        Told::Standing { resuming, .. } => Heard { admitted: !resuming, ..heard },
        Told::Seated(_) => Heard { open: false, admitted: false, unreported: true, ..heard },
        Told::Reported => Heard { unreported: false, here: true, ..heard },
        Told::Released => Heard { unreported: false, here: false, ..heard },
        Told::Kept { .. } => Heard { here: true, ..heard },
        // Another seal moved the head, or can have.
        Told::Moved(_) | Told::Again | Told::Waited => Heard { open: false, admitted: false, ..heard },
        _ => heard,
    }
}

/// What a wake may ask for.
pub open spec fn may_ask(act: Request, heard: Heard) -> bool {
    match act {
        Act::Seat { .. } => heard.open && heard.admitted,
        _ => true,
    }
}

/// The stage says what was heard, and which act it waits for.
pub open spec fn sound(run: Run, act: Request, heard: Heard) -> bool {
    match (run.stage, act) {
        (Stage::Admitting, Act::Admit) => heard.open && !heard.unreported,
        (Stage::Reporting, Act::Report(_)) | (Stage::Releasing(_), Act::Release) => heard.unreported,
        (Stage::Tidying, Act::Tidy) | (Stage::Finishing, Act::Resume) => heard.here && !heard.unreported,
        (Stage::Keeping, Act::Keep) | (Stage::Restoring, Act::Restore) | (Stage::Looking, Act::Look) => !heard.unreported,
        (Stage::Resuming, Act::Resume) | (Stage::Seating, Act::Seat { .. }) => !heard.unreported,
        (Stage::Waiting, Act::Wait(_)) | (Stage::Quarantining, Act::Quarantine(_)) => !heard.unreported,
        _ => false,
    }
}

/// The seats that a wake asked for, with those that it still can.
pub open spec fn seats_fit(run: Run, act: Request, seats: nat, most: nat) -> bool {
    match act {
        Act::Seat { .. } => run.left > 0 && seats + run.left + run.waits <= most + 1,
        Act::Quarantine(_) | Act::Report(_) | Act::Release | Act::Tidy => seats <= most,
        Act::Look | Act::Admit => run.left > 0 && seats + run.left + run.waits <= most,
        _ => seats + run.left + run.waits <= most,
    }
}

pub open spec fn asks_seat(turn: Turn<(), (), (), (), (), (), ()>) -> nat {
    match turn { Next::Ask(Act::Seat { .. }, _) => 1, _ => 0 }
}

/// A wake says that this node writes only after it heard of a writer that is here, and it never ends well with a writer that is
/// not reported.
pub open spec fn may_end(end: Result<End<()>, Unfinished<()>>, heard: Heard, resumed: bool) -> bool {
    &&& end matches Ok(End::Writing) ==> heard.here || resumed
    &&& heard.unreported ==> end is Err
}

/// **A wake seats only over a head that it has just read, and it ends.** Whatever it hears and in whatever order, it asks for a
/// seat only over a head that allowed one, whose standing it read after it, and where no Resume was pending. A head that moved
/// is read again first. It asks for at most as many seats as it may read the head and wait together. It says that this node
/// writes only over a writer whose seat is reported, or whose Resume is complete.
pub fn a_wake_seats_only_over_the_head_that_it_read(
    answers: Vec<Answer>, handed: bool, left: usize, waits: usize,
) -> (out: (Option<Request>, Ghost<Heard>, Ghost<nat>))
    ensures
        out.0 matches Some(act) ==> may_ask(act, out.1@),
        out.2@ <= left + waits,
{
    let mut answers = answers;
    let ghost mut heard = nothing();
    let ghost mut resumed = false;
    let ghost mut seats: nat = 0;
    let mut turn: Turn<(), (), (), (), (), (), ()> = begin(handed, left, waits);
    loop
        invariant
            seats <= left + waits,
            match turn {
                Next::Ask(act, run) =>
                    sound(run, act, heard) && may_ask(act, heard) && seats_fit(run, act, seats, (left + waits) as nat),
                Next::Done(end) => may_end(end, heard, resumed),
            },
        decreases answers@.len(),
    {
        match turn {
            Next::Ask(act, run) => match answers.pop() {
                None => return (Some(act), Ghost(heard), Ghost(seats)),
                Some(told) => {
                    proof {
                        heard = hears(heard, told);
                        resumed = resumed || told is Resumed;
                    }
                    turn = run.on(told);
                    proof { seats = (seats + asks_seat(turn)) as nat; }
                }
            },
            Next::Done(_) => return (None, Ghost(heard), Ghost(seats)),
        }
    }
}

/// **No writer serves before its report.** The writer whose report failed is released, and the caller hears why it failed.
fn an_unreported_writer_is_released<H, S, T, R, W, O, F>(run: WakeRun<H, F>, why: F) -> (out: Turn<H, S, T, R, W, O, F>)
    requires run.stage is Reporting,
    ensures out == ends::<H, S, T, R, W, O, F>(Err(Unfinished::Unreported(why))),
{
    let asked: Turn<H, S, T, R, W, O, F> = run.on(Told::Failed(why));
    match asked {
        Next::Ask(_, run) => run.on(Told::Released),
        other => other,
    }
}

/// **A wake ends a pending restore before it reads the head.** A handoff pins a Hot head, which carries none.
fn a_restore_ends_before_the_head_is_read<H, S, T, R, W, O, F>(run: WakeRun<H, F>) -> (out: Turn<H, S, T, R, W, O, F>)
    requires run.stage is Keeping, !run.handed,
    ensures out matches Next::Ask(act, _) && act == Act::<H, S, T, R, W>::Restore,
{
    run.on(Told::Vacant)
}

/// **A handoff goes over its one predecessor.** Where that head moved, nothing more is written.
fn a_handoff_is_tried_once<H, S, T, R, W, O, F>(left: usize, waits: usize, why: F) -> (out: Turn<H, S, T, R, W, O, F>)
    ensures out == ends::<H, S, T, R, W, O, F>(Err(Unfinished::Failed(why))),
{
    let run: WakeRun<H, F> = WakeRun { handed: true, left, waits, head: None, stage: Stage::Seating };
    run.on(Told::Moved(why))
}

/// **A wait is no attempt, and the waits end.** The last refusal of the keepers is told as it came.
fn the_waits_end<H, S, T, R, W, O, F>(left: usize, waits: usize, wait: W, why: F) -> (out: Turn<H, S, T, R, W, O, F>)
    ensures
        waits == 0 ==> out == ends::<H, S, T, R, W, O, F>(Err(Unfinished::Failed(why))),
        waits > 0 ==> (out matches Next::Ask(act, run) && act == Act::<H, S, T, R, W>::Wait(wait)
            && run.left == left && run.waits == waits - 1),
{
    let run: WakeRun<H, F> = WakeRun { handed: false, left, waits, head: None, stage: Stage::Seating };
    run.on(Told::Wait(wait, why))
}

/// **A writer that equivocated never serves.** The wake ends once the incident is on record.
fn an_equivocation_ends_the_wake<H, S, T, R, W, O, F>(left: usize, waits: usize, report: R) -> (out: Turn<H, S, T, R, W, O, F>)
    ensures out == ends::<H, S, T, R, W, O, F>(Err(Unfinished::Quarantined)),
{
    let run: WakeRun<H, F> = WakeRun { handed: false, left, waits, head: None, stage: Stage::Seating };
    let asked: Turn<H, S, T, R, W, O, F> = run.on(Told::Equivocated(report));
    match asked {
        Next::Ask(_, run) => run.on(Told::Quarantined),
        other => other,
    }
}

}
