// What bounds the attempts of one read.

use crate::step::{Loss, Next, Restarted, count, next};
use vstd::prelude::*;

verus! {

/// Whatever its attempts lose, one read restarts four times at most: thrice for a file and once for a unit.
fn a_read_restarts_four_times_at_most(losses: &[Loss]) -> (restarts: usize)
    ensures restarts <= 4,
{
    let mut held = Restarted { missing: 0, unreadable: false };
    let mut restarts = 0usize;
    let mut at = 0usize;
    while at < losses.len()
        invariant
            at <= losses@.len(),
            held.missing <= 3,
            restarts as int == count(held),
        decreases losses@.len() - at,
    {
        match next(held, losses[at]) {
            Next::Restart(after) => {
                held = after;
                restarts = restarts + 1;
            }
            _ => return restarts,
        }
        at = at + 1;
    }
    restarts
}

/// A failure that a newer root does not cure is told at once.
fn another_failure_is_told_at_once(held: Restarted) -> (out: Next)
    ensures out is Fail,
{
    next(held, Loss::Other)
}

}
