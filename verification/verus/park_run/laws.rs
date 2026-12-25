//! What a park leaves on this node and in the store, over every sequence of answers that it can hear.
//!
//! What the writer cuts and fences is in the writer's own areas, and what its seal does is Logkeeper's.

use crate::{contract::Next, park_run::*};
use vstd::prelude::*;

verus! {

pub type Request = Act<(), (), ()>;
pub type Answer = Told<(), (), (), ()>;
pub type Run = ParkRun<(), (), (), ()>;

/// What a park has heard.
pub ghost struct Heard {
    /// A writer of this node has the seat.
    pub held: bool,
    /// A fence of its segment may have been sent.
    pub fenced: bool,
    /// The root is cut, and the fence is at its end.
    pub cut: bool,
    pub sealed: bool,
    pub reported: bool,
    /// The end of the parked segment is on record.
    pub evident: bool,
}

pub open spec fn held() -> Heard {
    Heard { held: true, fenced: false, cut: false, sealed: false, reported: false, evident: false }
}

pub open spec fn hears(heard: Heard, told: Answer) -> Heard {
    match told {
        Told::Rolled(rolled) => Heard { held: !(rolled is Gone), ..heard },
        Told::Cut(_) => Heard { fenced: true, cut: true, ..heard },
        // An act that failed can have sent its fence.
        Told::Refused(_) | Told::Failed(_) => Heard { fenced: true, ..heard },
        Told::Sealed(_) => Heard { sealed: true, ..heard },
        Told::Released => Heard { held: false, ..heard },
        Told::Reported(_) => Heard { reported: true, ..heard },
        Told::Kept(_) => Heard { evident: true, ..heard },
        _ => heard,
    }
}

/// What a park may ask for.
pub open spec fn may_ask(act: Request, heard: Heard) -> bool {
    match act {
        Act::Roll | Act::Cut(_) => !heard.fenced,
        Act::Seal(_) => heard.held && heard.cut && !heard.sealed,
        Act::Report(_) | Act::Keep(_) => !heard.held && heard.sealed,
        Act::Drop(_) => !heard.held && heard.sealed && heard.reported && heard.evident,
        _ => true,
    }
}

/// The stage says what was heard, and which act it waits for.
pub open spec fn sound(run: Run, act: Request, heard: Heard) -> bool {
    match (run.stage, act) {
        (Stage::Rolling(_), Act::Roll) | (Stage::Preparing { .. }, Act::Prepare(_)) | (Stage::Cutting { .. }, Act::Cut(_)) =>
            heard.held && !heard.fenced && !heard.sealed,
        (Stage::Sealing, Act::Seal(_)) | (Stage::Asking(_), Act::Last(_)) | (Stage::Pausing(_), Act::Pause(_)) =>
            heard.held && heard.fenced && heard.cut && !heard.sealed,
        (Stage::Releasing(then), Act::Release) => then is Settle ==> heard.sealed,
        (Stage::Reporting, Act::Report(_)) => !heard.held && heard.sealed,
        (Stage::Keeping, Act::Keep(_)) => !heard.held && heard.sealed && heard.reported,
        (Stage::Dropping, Act::Drop(_)) => !heard.held && heard.sealed && heard.reported && heard.evident,
        _ => false,
    }
}

/// What a caller may take from the end of a park.
pub open spec fn may_end(end: Result<(), Unfinished<()>>, heard: Heard) -> bool {
    match end {
        Ok(_) => !heard.held && heard.sealed && heard.reported && heard.evident,
        Err(Unfinished::NotHeld) => !heard.held,
        Err(_) => true,
    }
}

/// **A park drops a segment only once its end is on record.** Whatever it hears and in whatever order, it seals only a root
/// that the writer it holds cut under its fence, it cuts no second root after a fence, and it reports, records and drops only
/// after the seal landed and this node gave its seat up. The segment goes last. A park that ends well did all of it.
pub fn a_park_drops_only_what_is_on_record(answers: Vec<Answer>, most: u32) -> (out: (Option<Request>, Ghost<Heard>))
    ensures out.0 matches Some(act) ==> may_ask(act, out.1@),
{
    let mut answers = answers;
    let ghost mut heard = held();
    let mut turn: Turn<(), (), (), ()> = begin(most);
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

/// **A writer whose fence may have been sent gives its seat up.** Every failure after the writer stopped does, and the caller
/// hears it once the seat is given up.
fn a_fenced_writer_is_released<P, C, D, F>(
    attempt: u32, most: u32, stage: Stage<P, C, D, F>, refused: bool, why: F,
) -> (out: Turn<P, C, D, F>)
    requires stage is Cutting || (!refused && (stage is Sealing || stage is Asking || stage is Pausing)),
    ensures out == goes::<P, C, D, F>(attempt, most, Act::Release, Stage::Releasing(Then::Fail(why))),
{
    let run: ParkRun<P, C, D, F> = ParkRun { attempt, most, stage };
    if refused { run.on(Told::Refused(why)) } else { run.on(Told::Failed(why)) }
}

/// **A writer that no fence reached goes on**, so its caller can try again.
fn an_uncertified_image_keeps_the_writer<P, C, D, F>(again: bool, idle: bool, why: F) -> (out: Turn<P, C, D, F>)
    ensures out == ends::<P, C, D, F>(Err(Unfinished::Failed(why))),
{
    let run: ParkRun<P, C, D, F> = ParkRun { attempt: 1, most: 1, stage: Stage::Cutting { again, idle } };
    run.on(Told::Uncertified(why))
}

/// **A writer that a roll of this park seated is released when the park cannot prepare.** It serves nobody. Where the cut is
/// refused before any fence it stays seated, and `settle_unparked` or `park_left` takes it up.
fn an_unserved_writer_is_released<P, C, D, F>(again: bool, reseated: bool, why: F) -> (out: Turn<P, C, D, F>)
    requires again || reseated,
    ensures out == goes::<P, C, D, F>(1, 1, Act::Release, Stage::Releasing(Then::Fail(why))),
{
    let run: ParkRun<P, C, D, F> = ParkRun { attempt: 1, most: 1, stage: Stage::Preparing { again, reseated } };
    run.on(Told::Failed(why))
}

/// **Only an idle park rolls again, and once.** A controlled park was decided on the writer that it had.
fn a_park_rolls_again_once<P, C, D, F>(again: bool, idle: bool, ready: P, why: F) -> (out: Turn<P, C, D, F>)
    requires again || !idle,
    ensures out == goes::<P, C, D, F>(1, 1, Act::Release, Stage::Releasing(Then::Fail(why))),
{
    let run: ParkRun<P, C, D, F> = ParkRun { attempt: 1, most: 1, stage: Stage::Cutting { again, idle } };
    run.on(Told::Expired(ready, why))
}

/// **A seal is repeated only for a root that nobody could cut again.** The attempts end, and the failure is told as it came.
fn a_seal_is_repeated_only_for_the_last_root<P, C, D, F>(
    attempt: u32, most: u32, cut: C, last: bool, why: F,
) -> (out: Turn<P, C, D, F>)
    ensures out == if last {
        goes::<P, C, D, F>(attempt, most, Act::Pause(attempt), Stage::Pausing(cut))
    } else {
        goes::<P, C, D, F>(attempt, most, Act::Release, Stage::Releasing(Then::Fail(why)))
    },
{
    let run: ParkRun<P, C, D, F> = ParkRun { attempt, most, stage: Stage::Asking(why) };
    run.on(Told::Last { cut, last })
}

fn a_lasting_refusal_is_not_repeated<P, C, D, F>(
    attempt: u32, most: u32, cut: C, passing: bool, why: F,
) -> (out: Turn<P, C, D, F>)
    requires !passing || attempt >= most,
    ensures out == goes::<P, C, D, F>(attempt, most, Act::Release, Stage::Releasing(Then::Fail(why))),
{
    let run: ParkRun<P, C, D, F> = ParkRun { attempt, most, stage: Stage::Sealing };
    run.on(Told::Unsealed { cut, why, passing })
}

}
