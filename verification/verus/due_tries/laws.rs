// What the due runner relies on when it counts the failures of a due and tells an operator.
use crate::attempt_step::{Tried, Tries, failing_for, tries_after};
use vstd::prelude::*;

verus! {

/// No age lies between two failures untold: a later failure is judged from the age at which the one before it was judged,
/// however many claims, renewals and waits came between them.
fn the_ages_of_two_failures_meet(prior: Tries, now: i64, later: i64)
    requires prior.wf(), 0 <= now <= later, prior.first.is_some() ==> 0 <= prior.first.unwrap() <= now,
{
    let one = tries_after(prior, Tried::Failed { now });
    let kept = tries_after(one, Tried::Undecided);
    let two = tries_after(kept, Tried::Failed { now: later });
    let first = failing_for(prior, one);
    let second = failing_for(kept, two);
    assert(second.before == first.failing);
}

/// A success ends the count, so the next failure begins at the age zero.
fn a_success_forgets_the_failures(prior: Tries, now: i64)
    requires prior.wf(),
{
    let done = tries_after(prior, Tried::Succeeded);
    let failed = tries_after(done, Tried::Failed { now });
    let age = failing_for(done, failed);
    assert(done.wf());
    assert(failed.failures == 1 && age.before == 0 && age.failing == 0);
}

/// A clock that was put back hides no failure for longer than it was wrong: the item counts from the new time on.
fn a_first_failure_ahead_of_the_clock_begins_anew(failures: u8, ahead: i64, now: i64, later: i64)
    requires 0 < failures, 0 <= now < ahead, now <= later,
{
    let prior = Tries { failures, first: Some(ahead), last: Some(ahead) };
    let one = tries_after(prior, Tried::Failed { now });
    let two = tries_after(one, Tried::Failed { now: later });
    let age = failing_for(one, two);
    assert(age.failing == later - now);
}

}
