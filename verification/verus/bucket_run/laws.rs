//! When the keys of the recovery images go, over every sequence of answers that the end of a bucket can hear.
//!
//! That a round of the keepers' clock is certain about the expiry is Logkeeper's (`IrreversibleDeadline`). That no image is sealed
//! in two buckets, and that no reader is admitted past the expiry of its bucket, is `barrier.rs` and `PartnerRecovery::open_source`,
//! by reading. That a pass ends the buckets beside its look at the databases is a shell rule.

use crate::{bucket_run::*, contract::Next};
use vstd::prelude::*;

verus! {

pub type Request = Act<(), ()>;
pub type Answer = Told<(), (), ()>;

/// What the end of a bucket has heard.
pub ghost struct Heard {
    /// The expiry has passed for certain.
    pub expired: bool,
    /// Both regions answered that the keys are gone.
    pub keyless: bool,
    pub closed: bool,
}

pub open spec fn nothing() -> Heard { Heard { expired: false, keyless: false, closed: false } }

pub open spec fn hears(heard: Heard, told: Answer) -> Heard {
    match told {
        Told::Expired(_) => Heard { expired: true, ..heard },
        Told::Destroyed(_) => Heard { keyless: true, ..heard },
        Told::Closed => Heard { closed: true, ..heard },
        Told::Lives => heard,
        Told::Failed(_) => heard,
    }
}

pub open spec fn may_ask(act: Request, heard: Heard) -> bool {
    match act {
        Act::Judge => true,
        Act::Destroy(_) => heard.expired,
        Act::Close(_) => heard.expired && heard.keyless,
    }
}

/// The stage says what was heard, and which act it waits for.
pub open spec fn sound(run: BucketRun, act: Request, heard: Heard) -> bool {
    match (run.stage, act) {
        (Stage::Judging, Act::Judge) => heard == nothing(),
        (Stage::Destroying, Act::Destroy(_)) => heard.expired && !heard.keyless && !heard.closed,
        (Stage::Closing, Act::Close(_)) => heard.expired && heard.keyless && !heard.closed,
        _ => false,
    }
}

pub open spec fn may_end(end: Result<End, Unfinished<()>>, heard: Heard) -> bool {
    match end {
        Ok(End::Kept) => heard == nothing(),
        Ok(End::Closed) => heard.expired && heard.keyless && heard.closed,
        Err(_) => true,
    }
}

/// **Keys go only once the reason to keep them has ended for certain, and the bucket is closed only once both regions said that
/// they are gone.** Whatever is heard and in whatever order, an answer that is not known counts for neither.
pub fn keys_go_only_after_their_expiry(answers: Vec<Answer>) -> (out: (Option<Request>, Ghost<Heard>))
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

/// **A region that gave no answer keeps the bucket open**, so the next pass goes on with it.
fn a_silent_region_leaves_the_bucket_open<E, D, F>(why: F) -> (out: Turn<E, D, F>)
    ensures out == ends::<E, D, F>(Err(Unfinished::Failed(why))),
{
    let run = BucketRun { stage: Stage::Destroying };
    run.on(Told::Failed(why))
}

/// **Keys whose expiry has passed go.** Nothing else is asked first.
fn expired_keys_go<E, D, F>(bucket: E) -> (out: Turn<E, D, F>)
    ensures out == next::<E, D, F>(Act::Destroy(bucket), Stage::Destroying),
{
    let run = BucketRun { stage: Stage::Judging };
    run.on(Told::Expired(bucket))
}

}
