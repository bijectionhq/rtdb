//! What a roll leaves on this node, over every sequence of answers that it can hear.
//!
//! What the writer does with its segment is in the writer's own areas, and which tenure goes on is in `seat_ownership`.

use crate::{contract::Next, roll_run::*};
use vstd::prelude::*;

verus! {

pub type Request = Act<(), (), (), (), ()>;
pub type Answer = Told<(), (), (), (), (), ()>;
pub type Run = RollRun<(), ()>;

/// What a roll has heard.
pub ghost struct Heard {
    /// A writer of this node has the seat.
    pub held: bool,
    /// The segment of that writer is fenced.
    pub fenced: bool,
    /// The capability of the writer that was taken down is here, and nothing sealed with it.
    pub withdrawn: bool,
    /// A fresh writer is open that no seat has.
    pub open: bool,
    /// The head finds that fresh writer.
    pub found: bool,
}

pub open spec fn due() -> Heard { Heard { held: true, fenced: false, withdrawn: false, open: false, found: false } }

pub open spec fn hears(heard: Heard, told: Answer) -> Heard {
    match told {
        Told::Fenced => Heard { fenced: true, ..heard },
        Told::Withdrawn(writer) => Heard { withdrawn: writer is Some, ..heard },
        Told::Released => Heard { held: false, ..heard },
        Told::Won(_) => Heard { withdrawn: false, ..heard },
        Told::Opened(_) | Told::Strayed(_) => Heard { open: true, found: false, ..heard },
        Told::Confirmed(_) => Heard { found: true, ..heard },
        Told::Installed => Heard { held: true, fenced: false, open: false, ..heard },
        Told::Closed => Heard { open: false, found: false, ..heard },
        _ => heard,
    }
}

/// What a roll may ask for.
pub open spec fn may_ask(act: Request, heard: Heard) -> bool {
    match act {
        Act::Withdraw => heard.fenced,
        Act::Reseal(_) => !heard.held && heard.withdrawn,
        Act::Reopen(_) | Act::Open(_) => !heard.held && !heard.open,
        Act::Install(_) => !heard.held && heard.open && heard.found,
        _ => true,
    }
}

/// The stage says what was heard, and which act it waits for.
pub open spec fn sound(run: Run, act: Request, heard: Heard) -> bool {
    match (run.stage, act) {
        (Stage::Marking, Act::Mark) | (Stage::Rolling, Act::Roll) => heard.held && !heard.fenced && !heard.open,
        (Stage::Withdrawing, Act::Withdraw) => heard.held && heard.fenced && !heard.open,
        (Stage::Releasing(then), Act::Release) => heard.held && !heard.open && (then is Reseal ==> heard.withdrawn),
        (Stage::Resealing, Act::Reseal(_)) | (Stage::Reopening, Act::Reopen(_)) => !heard.held && !heard.open,
        (Stage::Opening, Act::Open(_)) => !heard.held && !heard.open,
        (Stage::Confirming, Act::Confirm(_)) | (Stage::Closing(_), Act::Close(_)) => !heard.held && heard.open,
        (Stage::Installing, Act::Install(_)) => !heard.held && heard.open && heard.found,
        _ => false,
    }
}

/// What a caller may take from the end of a roll.
pub open spec fn may_end(end: Result<End, Unfinished<()>>, heard: Heard) -> bool {
    match end {
        Ok(End::Kept) | Ok(End::InPlace) | Ok(End::Reseated) => heard.held && !heard.fenced && !heard.open,
        Ok(End::Released) => !heard.held && !heard.open,
        Err(_) => true,
    }
}

/// **A roll never leaves two writers, and it never hides that there is none.** Whatever it hears and in whatever order, it
/// seals onto fresh members and opens a writer only after this node gave up the seat of the old one. It seats only a writer
/// that the head was found to name. A roll that ends well either leaves a seated writer whose segment is not fenced, or says
/// that this node holds none, and then no writer is left open beside the seat.
pub fn a_roll_never_leaves_two_writers(answers: Vec<Answer>) -> (out: (Option<Request>, Ghost<Heard>))
    ensures out.0 matches Some(act) ==> may_ask(act, out.1@),
{
    let mut answers = answers;
    let ghost mut heard = due();
    let mut turn: Turn<(), (), (), (), (), ()> = begin();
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

/// **A writer that the failure withdrew gives its seat up.** The caller hears the failure once the seat is given up.
fn a_vacated_seat_is_released<W, K, O, S, N, F>(why: F) -> (out: Turn<W, K, O, S, N, F>)
    ensures out == goes::<W, K, O, S, N, F>(Act::Release, Stage::Releasing(Then::Fail(why))),
{
    let run: RollRun<W, F> = RollRun { stage: Stage::Rolling };
    run.on(Told::Vacated(why))
}

/// **Why a roll failed is told as it came**, after the seat was given up or the writer that was not seated was closed.
fn a_failure_is_told_as_it_came<W, K, O, S, N, F>(released: bool, why: F) -> (out: Turn<W, K, O, S, N, F>)
    ensures out == ends::<W, K, O, S, N, F>(Err(Unfinished::Failed(why))),
{
    if released {
        let run: RollRun<W, F> = RollRun { stage: Stage::Releasing(Then::Fail(why)) };
        run.on(Told::Released)
    } else {
        let run: RollRun<W, F> = RollRun { stage: Stage::Closing(Some(why)) };
        run.on(Told::Closed)
    }
}

/// **A roll whose writer could not be taken down in order gives the seat up too.**
fn a_failed_withdrawal_releases<W, K, O, S, N, F>(why: F) -> (out: Turn<W, K, O, S, N, F>)
    ensures out == goes::<W, K, O, S, N, F>(Act::Release, Stage::Releasing(Then::Fail(why))),
{
    let run: RollRun<W, F> = RollRun { stage: Stage::Withdrawing };
    run.on(Told::Failed(why))
}

/// **A fresh writer that the head does not find is closed**, and the caller hears why.
fn a_refused_writer_is_closed<W, K, O, S, N, F>(writer: S, why: F) -> (out: Turn<W, K, O, S, N, F>)
    ensures out == goes::<W, K, O, S, N, F>(Act::Close(writer), Stage::Closing(Some(why))),
{
    let run: RollRun<W, F> = RollRun { stage: Stage::Confirming };
    run.on(Told::Refused(writer, why))
}

/// **A marked head is not rolled.** It waits as it is for its resolution, and this node gives its seat up.
fn a_marked_head_is_not_rolled<W, K, O, S, N, F>() -> (out: Turn<W, K, O, S, N, F>)
    ensures out == goes::<W, K, O, S, N, F>(Act::Release, Stage::Releasing(Then::Tell)),
{
    let run: RollRun<W, F> = RollRun { stage: Stage::Marking };
    run.on(Told::Marked(true))
}

/// **A seal that was refused before any fence costs no writer.** One opens again on the segment that the refusal left.
fn a_refused_seal_reopens<W, K, O, S, N, F>(kept: K) -> (out: Turn<W, K, O, S, N, F>)
    ensures out == goes::<W, K, O, S, N, F>(Act::Reopen(kept), Stage::Reopening),
{
    let run: RollRun<W, F> = RollRun { stage: Stage::Resealing };
    run.on(Told::Unfenced(kept))
}

}
