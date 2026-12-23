// What bounds the attempts of one read.

use crate::step::{Loss, Next, Restarted, Snapshot, count, next};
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
        match next(held, losses[at], Snapshot::Renewed) {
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
fn another_failure_is_told_at_once(held: Restarted, snapshot: Snapshot) -> (out: Next)
    ensures out is Fail,
{
    next(held, Loss::Other, snapshot)
}

/// A read of a snapshot that its transaction keeps never restarts, and one that an erase overtook asks for a new transaction.
fn a_kept_snapshot_is_read_once(held: Restarted, loss: Loss) -> (out: Next)
    ensures !(out is Restart), loss is Erased ==> out is Superseded,
{
    next(held, loss, Snapshot::Kept)
}

}
