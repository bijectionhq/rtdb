//! What a release leaves of an import, over every sequence of answers that it can hear.
//!
//! That a spent id is never born is Logkeeper's head slot. That an import of a spent id stops before it opens the source's image is
//! `PartnerRecovery::answer`, by reading.

use crate::{contract::Next, release_run::*};
use vstd::prelude::*;

verus! {

pub type Request = Act<()>;
pub type Answer = Told<(), ()>;

/// What a release has heard.
pub ghost struct Heard {
    /// The source's record names the replacement and holds no receipt.
    pub open: bool,
    /// The id of the replacement is spent.
    pub spent: bool,
    /// The witness answered after that, and named no replacement for the source.
    pub unexposed: bool,
    pub freed: bool,
    pub returned: bool,
}

pub open spec fn nothing() -> Heard {
    Heard { open: false, spent: false, unexposed: false, freed: false, returned: false }
}

pub open spec fn hears(heard: Heard, told: Answer) -> Heard {
    match told {
        Told::Found(Found::Open(_)) => Heard { open: true, ..heard },
        Told::Found(Found::Freed(_)) | Told::Freed(_) => Heard { freed: true, ..heard },
        Told::Slot { spent, .. } => Heard { spent, ..heard },
        Told::Witness { names, .. } => Heard { unexposed: heard.spent && !names, ..heard },
        Told::Returned => Heard { returned: true, ..heard },
        _ => heard,
    }
}

/// What a release may ask for.
pub open spec fn may_ask(act: Request, heard: Heard) -> bool {
    match act {
        Act::Look => true,
        Act::Slot(_) | Act::Witness(_) => heard.open,
        Act::Free(_) => heard.open && heard.spent && heard.unexposed,
        Act::Return(_) => heard.freed,
    }
}

/// The stage says what was heard, and which act it waits for.
pub open spec fn sound(run: ReleaseRun, act: Request, heard: Heard) -> bool {
    match (run.stage, act) {
        (Stage::Looking, Act::Look) => heard == nothing(),
        (Stage::Judging, Act::Slot(_)) => heard.open && !heard.freed,
        (Stage::Asking, Act::Witness(_)) => heard.open && heard.spent && !heard.freed,
        (Stage::Freeing, Act::Free(_)) => heard.open && heard.spent && heard.unexposed && !heard.freed,
        (Stage::Returning, Act::Return(_)) => heard.freed,
        _ => false,
    }
}

/// What an operator may take from the end of a release.
pub open spec fn may_end(end: Result<(), Unfinished<()>>, heard: Heard) -> bool {
    match end {
        Ok(_) => heard.freed && heard.returned,
        Err(Unfinished::Refused(_)) => !heard.freed,
        Err(Unfinished::Failed { wrote, .. }) => !wrote ==> !heard.freed,
        Err(Unfinished::Unsettled) => true,
    }
}

/// **A source is freed only from a replacement that can never be born and that the witness does not name.** Whatever a release
/// hears and in whatever order, it writes the source's record only after it read that the record names the replacement without a
/// receipt, that the id is spent, and after that that the witness names no replacement. It gives a route up only for a source
/// that is free.
pub fn a_source_is_freed_only_from_a_replacement_that_is_never_born(answers: Vec<Answer>) -> (out: (Option<Request>, Ghost<Heard>))
    ensures out.0 matches Some(act) ==> may_ask(act, out.1@),
{
    let mut answers = answers;
    let ghost mut heard = nothing();
    let mut turn: Turn<(), ()> = begin();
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

/// **A witness that cannot be asked counts as one that names the replacement.** The operator hears the failure, and nothing is
/// written.
fn a_witness_without_an_answer_frees_nothing<T, F>(why: F) -> (out: Turn<T, F>)
    ensures out == ends::<T, F>(Err(Unfinished::Failed { why, wrote: false })),
{
    let run = ReleaseRun { stage: Stage::Asking };
    run.on(Told::Failed(why))
}

/// **A release that stopped is finished by its repeat**, without another look at the witness.
fn a_repeat_goes_on<T, F>(record: T) -> (out: Turn<T, F>)
    ensures out == next::<T, F>(Act::Return(record), Stage::Returning),
{
    let run = ReleaseRun { stage: Stage::Looking };
    run.on(Told::Found(Found::Freed(record)))
}

/// **An import that ended is never released.**
fn a_receipt_stands<T, F>() -> (out: Turn<T, F>)
    ensures out == refuses::<T, F>(Why::Installed),
{
    let run = ReleaseRun { stage: Stage::Looking };
    run.on(Told::Found(Found::Installed))
}

fn a_changed_record_stops_release<T, F>(record: T) -> (out: Turn<T, F>)
    ensures out == refuses::<T, F>(Why::Moved),
{
    let witness = ReleaseRun { stage: Stage::Asking };
    let turn: Turn<T, F> = witness.on(Told::Witness { record, names: false });
    match turn {
        Next::Ask(Act::Free(_), run) => run.on(Told::Moved),
        _ => Next::Done(Err(Unfinished::Unsettled)),
    }
}

fn a_newly_freed_source_returns_its_claim<T, F>(record: T) -> (out: Turn<T, F>)
    ensures out == next::<T, F>(Act::Return(record), Stage::Returning),
{
    let run = ReleaseRun { stage: Stage::Freeing };
    run.on(Told::Freed(record))
}

fn write_failure_preserves_uncertainty<T, F>(returning: bool, why: F) -> (out: Turn<T, F>)
    ensures out == ends::<T, F>(Err(Unfinished::Failed { why, wrote: true })),
{
    let stage = if returning { Stage::Returning } else { Stage::Freeing };
    ReleaseRun { stage }.on(Told::Failed(why))
}

}
