//! What stands of a replacement when it can be served, over every sequence of answers that a birth can hear.
//!
//! Every act that writes can be repeated, and no record of an erase is taken back, so what one attempt leaves is what the next one
//! finds. That the replacement's files are written under every closure of the image, and that `ImageErases::answered` refuses an
//! open erase that they don't mask, also one of an ancestor, is by reading.

use crate::{contract::Next, replacement_run::*};
use vstd::prelude::*;

verus! {

pub type Request = Act<(), ()>;
pub type Answer = Told<(), (), ()>;

/// What a birth has heard.
pub ghost struct Heard {
    /// The open erases are on record: this attempt wrote them, or it found the root of one that did.
    pub owed: bool,
    pub rooted: bool,
    pub headed: bool,
    pub armed: bool,
}

pub open spec fn nothing() -> Heard { Heard { owed: false, rooted: false, headed: false, armed: false } }

pub open spec fn hears(heard: Heard, told: Answer) -> Heard {
    match told {
        Told::Root(_) => Heard { owed: true, rooted: true, ..heard },
        Told::Owed(_) => Heard { owed: true, ..heard },
        Told::Published(_) => Heard { rooted: true, ..heard },
        Told::Headed(_) => Heard { headed: true, ..heard },
        Told::Armed(_) => Heard { armed: true, ..heard },
        _ => heard,
    }
}

pub open spec fn may_ask(act: Request, heard: Heard) -> bool {
    match act {
        Act::Publish(_) => heard.owed,
        Act::Head(_) => heard.owed && heard.rooted,
        Act::Arm(_) => heard.owed && heard.rooted && heard.headed,
        _ => !heard.rooted,
    }
}

/// The stage says what was heard, and which act it waits for.
pub open spec fn sound(run: ReplacementRun<()>, act: Request, heard: Heard) -> bool {
    match (run.stage, act) {
        (Stage::Looking, Act::Look) => heard == nothing(),
        (Stage::Asking, Act::Ask) => heard == nothing(),
        (Stage::Withdrawing, Act::Withdraw) => heard == nothing(),
        (Stage::Importing, Act::Import) => heard == nothing(),
        (Stage::Owing, Act::Owe(_)) => heard == nothing(),
        (Stage::Publishing, Act::Publish(_)) => heard.owed && !heard.rooted && !heard.headed,
        (Stage::Confirming(_), Act::Confirm) => heard.owed && !heard.rooted && !heard.headed,
        (Stage::Heading, Act::Head(_)) => heard.owed && heard.rooted && !heard.headed,
        (Stage::Arming, Act::Arm(_)) => heard.owed && heard.rooted && heard.headed,
        _ => false,
    }
}

pub open spec fn may_end(end: Result<(), Unfinished<()>>, heard: Heard) -> bool {
    match end {
        Ok(_) => heard.owed && heard.rooted && heard.headed && heard.armed,
        Err(Unfinished::Disposed) => heard == nothing(),
        Err(Unfinished::Another) => !heard.headed,
        Err(_) => true,
    }
}

/// **No root and no head of a replacement stands without the source's open erases on record.** Whatever a birth hears and in
/// whatever order, it publishes the root only after them and creates the head only on such a root. So an erase that was open at the
/// cut is owed in the new region from the first moment that the replacement can be served.
pub fn open_erases_come_before_the_replacement(answers: Vec<Answer>) -> (out: (Option<Request>, Ghost<Heard>))
    ensures out.0 matches Some(act) ==> may_ask(act, out.1@),
{
    let mut answers = answers;
    let ghost mut heard = nothing();
    let mut turn: Turn<(), (), ()> = begin();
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

/// **A publication without an answer is settled by a look at the root.**
fn a_lost_answer_is_settled_by_a_look<C, H, F>(why: F) -> (out: Turn<C, H, F>)
    ensures out == next::<C, H, F>(Act::Confirm, Stage::Confirming(why)),
{
    let run = ReplacementRun { stage: Stage::Publishing };
    run.on(Told::Failed(why))
}

/// **A replacement that is disposed is never born again.**
fn a_disposed_replacement_is_not_born<C, H, F>() -> (out: Turn<C, H, F>)
    ensures out == ends::<C, H, F>(Err(Unfinished::Disposed)),
{
    let run = ReplacementRun { stage: Stage::Withdrawing };
    run.on(Told::Withdrawn)
}

fn publication_readback<C, H, F>(why: F, read: Result<Option<C>, F>) -> (out: Turn<C, H, F>)
    ensures out == match read {
        Ok(Some(root)) => next::<C, H, F>(Act::Head(root), Stage::Heading),
        Ok(None) => ends::<C, H, F>(Err(Unfinished::Failed(why))),
        Err(failure) => ends::<C, H, F>(Err(Unfinished::Failed(failure))),
    },
{
    let publish = ReplacementRun { stage: Stage::Publishing };
    let turn: Turn<C, H, F> = publish.on(Told::Failed(why));
    match turn {
        Next::Ask(Act::Confirm, run) => run.on(match read {
            Ok(Some(root)) => Told::Root(root),
            Ok(None) => Told::NoRoot,
            Err(failure) => Told::Failed(failure),
        }),
        _ => Next::Done(Err(Unfinished::Unsettled)),
    }
}

fn a_missing_root_requires_a_disposal_check<C, H, F>(disposed: bool) -> (out: Turn<C, H, F>)
    ensures out == if disposed {
        next::<C, H, F>(Act::Withdraw, Stage::Withdrawing)
    } else {
        next::<C, H, F>(Act::Import, Stage::Importing)
    },
{
    let lookup = ReplacementRun { stage: Stage::Looking };
    let turn: Turn<C, H, F> = lookup.on(Told::NoRoot);
    match turn {
        Next::Ask(Act::Ask, run) => run.on(if disposed { Told::Disposed } else { Told::Lives }),
        _ => Next::Done(Err(Unfinished::Unsettled)),
    }
}

fn only_the_matching_head_is_armed<C, H, F>(head: Option<H>) -> (out: Turn<C, H, F>)
    ensures out == match head {
        Some(h) => next::<C, H, F>(Act::Arm(h), Stage::Arming),
        None => ends::<C, H, F>(Err(Unfinished::Another)),
    },
{
    let run = ReplacementRun { stage: Stage::Heading };
    run.on(match head {
        Some(h) => Told::Headed(h),
        None => Told::Another,
    })
}

}
