//! What an import leaves in Control, over every sequence of answers that it can hear.
//!
//! That each register takes one of two concurrent writes is the store's. That a birth recorded after the reservation is refused
//! is `ControlRecords::create_named`, by reading.

use crate::{contract::Next, import_run::*};
use vstd::prelude::*;

verus! {

pub type Request = Act<(), (), ()>;
pub type Answer = Told<(), (), (), (), ()>;

/// What an import has heard.
pub ghost struct Heard {
    /// The replacement's claim names this source.
    pub claimed: bool,
    pub reserved: bool,
    /// The id was free after the route was reserved.
    pub free: bool,
    pub vouched: bool,
    /// The source's record names this import.
    pub bound: bool,
    pub born: bool,
    pub installed: bool,
    /// The source's record names another replacement.
    pub lost: bool,
    /// The claim says that the replacement is given back.
    pub given: bool,
}

pub open spec fn nothing() -> Heard {
    Heard {
        claimed: false, reserved: false, free: false, vouched: false, bound: false, born: false, installed: false, lost: false,
        given: false,
    }
}

pub open spec fn hears(heard: Heard, told: Answer) -> Heard {
    match told {
        Told::Found(Found::Bound(_)) => Heard { bound: true, ..heard },
        Told::Found(Found::Installed(_)) => Heard { bound: true, installed: true, ..heard },
        Told::Found(Found::Elsewhere) => Heard { lost: true, ..heard },
        Told::Taken(_) => Heard { claimed: true, ..heard },
        Told::Reserved(_) => Heard { reserved: true, ..heard },
        Told::Vetted { free, .. } => Heard { free, ..heard },
        Told::Vouched => Heard { vouched: true, ..heard },
        Told::TakenBack | Told::Given(Given::Back) => Heard { given: true, ..heard },
        Told::Born { .. } => Heard { born: true, ..heard },
        Told::Settled(_) => Heard { installed: true, ..heard },
        _ => heard,
    }
}

/// What an import may ask for.
pub open spec fn may_ask(act: Request, heard: Heard) -> bool {
    match act {
        Act::Reserve(_) => heard.claimed,
        Act::Vet(_) => heard.claimed && heard.reserved,
        Act::Vouch(_) => heard.claimed && heard.reserved && heard.free,
        Act::Bind => heard.vouched && heard.reserved && heard.free && !heard.given,
        Act::Bear(_) => heard.bound && !heard.given,
        Act::Settle { .. } => heard.bound && heard.born && !heard.given,
        Act::GiveBack(Why::Elsewhere) => heard.lost,
        Act::GiveBack(Why::Used) => !heard.bound && !heard.vouched,
        Act::Release => heard.given && !heard.bound,
        Act::Look | Act::Check | Act::Take | Act::Again => true,
    }
}

/// The stage says what was heard, and which act it waits for.
pub open spec fn sound(run: ImportRun<()>, act: Request, heard: Heard) -> bool {
    let early = !heard.bound && !heard.vouched && !heard.given && !heard.lost;
    match (run.stage, act) {
        (Stage::Looking, Act::Look) | (Stage::Checking, Act::Check) => early && !heard.claimed,
        (Stage::Taking, Act::Take) => early,
        (Stage::Reserving, Act::Reserve(_)) => early && heard.claimed,
        (Stage::Vetting, Act::Vet(_)) => early && heard.claimed && heard.reserved,
        (Stage::Vouching, Act::Vouch(_)) => early && heard.claimed && heard.reserved && heard.free,
        (Stage::Giving(Why::Used), Act::GiveBack(Why::Used)) => early,
        (Stage::Giving(Why::Elsewhere), Act::GiveBack(Why::Elsewhere)) => heard.lost && !heard.bound,
        (Stage::Releasing(_), Act::Release) => heard.given && !heard.bound,
        (Stage::Binding, Act::Bind) =>
            heard.vouched && heard.reserved && heard.free && !heard.bound && !heard.given && !heard.lost,
        (Stage::Bearing, Act::Bear(_)) | (Stage::Doubting(_), Act::Again) => heard.bound && !heard.given,
        (Stage::Settling, Act::Settle { .. }) => heard.bound && heard.born && !heard.given,
        _ => false,
    }
}

/// What a caller may take from the end of an import.
pub open spec fn may_end(end: Result<(), Unfinished<()>>, heard: Heard) -> bool {
    match end {
        Ok(_) => heard.installed,
        // A refusal is definite: this call bound the source to nothing.
        Err(Unfinished::Refused(_) | Unfinished::Overtaken) => !heard.bound,
        Err(Unfinished::Failed { wrote, .. }) => !wrote ==> !heard.claimed && !heard.bound,
        Err(Unfinished::Unsettled) => true,
    }
}

/// **A source is bound only to an id that is free and held.** Whatever an import hears and in whatever order, it creates the
/// source's record only after the id was free under its reserved route and the claim vouched for it. It gives a route up only for
/// a claim that is given back, and never one of a source that it found bound to this replacement. It bears nothing for a source
/// that is not bound, and it ends well only with the receipt that the source's record holds.
pub fn a_source_is_bound_only_to_a_free_id(answers: Vec<Answer>) -> (out: (Option<Request>, Ghost<Heard>))
    ensures out.0 matches Some(act) ==> may_ask(act, out.1@),
{
    let mut answers = answers;
    let ghost mut heard = nothing();
    let mut turn: Turn<(), (), (), (), ()> = begin();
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

/// **A start after a crash goes on with the import that is bound.** It takes no second look at the id, which its own birth uses by
/// then.
fn a_bound_import_goes_on<K, W, H, P, F>(record: W) -> (out: Turn<K, W, H, P, F>)
    ensures out == next::<K, W, H, P, F>(Act::Bear(record), Stage::Bearing),
{
    let run: ImportRun<F> = ImportRun { stage: Stage::Looking };
    run.on(Told::Found(Found::Bound(record)))
}

/// **An operator's repeat gets the receipt that stands**, and bears nothing.
fn a_repeat_gets_the_receipt<K, W, H, P, F>(receipt: P) -> (out: Turn<K, W, H, P, F>)
    ensures out == ends::<K, W, H, P, F>(Ok(receipt)),
{
    let run: ImportRun<F> = ImportRun { stage: Stage::Looking };
    run.on(Told::Found(Found::Installed(receipt)))
}

/// **An import under other terms touches nothing of the one that stands**, whose id it names.
fn another_fence_gives_nothing_back<K, W, H, P, F>(binding: bool) -> (out: Turn<K, W, H, P, F>)
    ensures out == ends::<K, W, H, P, F>(Err(Unfinished::Refused(Why::Elsewhere))),
{
    let run: ImportRun<F> = ImportRun { stage: if binding { Stage::Binding } else { Stage::Looking } };
    run.on(Told::Found(Found::Otherwise))
}

/// **An id that another attempt vouched for is never told as used.** It may be in use by the birth of this very import.
fn another_attempt_is_told<K, W, H, P, F>(why: Why) -> (out: Turn<K, W, H, P, F>)
    ensures out == ends::<K, W, H, P, F>(Err(Unfinished::Overtaken)),
{
    let run: ImportRun<F> = ImportRun { stage: Stage::Giving(why) };
    run.on(Told::Given(Given::Vouched))
}

/// **A birth without an answer is looked for, and is never taken as done.**
fn a_birth_in_doubt_is_looked_for<K, W, H, P, F>(why: F) -> (out: Turn<K, W, H, P, F>)
    ensures out == next::<K, W, H, P, F>(Act::Again, Stage::Doubting(why)),
{
    let run: ImportRun<F> = ImportRun { stage: Stage::Bearing };
    run.on(Told::Failed(why))
}

fn a_doubt_that_finds_no_receipt_is_told<K, W, H, P, F>(why: F, record: W) -> (out: Turn<K, W, H, P, F>)
    ensures out == ends::<K, W, H, P, F>(Err(Unfinished::Failed { why, wrote: true })),
{
    let run: ImportRun<F> = ImportRun { stage: Stage::Doubting(why) };
    run.on(Told::Found(Found::Bound(record)))
}

}
