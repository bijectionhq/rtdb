//! What a sweep of data keys may say and touch.

use crate::key_step::*;
use vstd::prelude::*;

verus! {

/// A key that only the list of unretired keys names is reported retired only with a tombstone in both regions, and it is
/// touched only if one region already holds its tombstone. So a sweep never kills a key that no admission named.
pub fn an_unlisted_key_dies_by_no_sweep(before: Key, reconciled: Key) -> (out: (bool, bool))
    ensures
        out.0 ==> before is Unsettled,
        out.1 ==> out.0 && reconciled is Tombstoned,
{
    match settles(before) {
        Settle::Reconcile => (true, matches!(after(reconciled), After::Retired)),
        Settle::Gone | Settle::Left | Settle::Refused => (false, false),
    }
}

/// No position after `limit`, and none of the segment after the barrier, is among those whose keys may go.
pub fn a_barrier_stays_behind_the_checkpoint(barrier: Barrier, limit: u64, covered: bool, accounted: bool) -> (open: bool)
    ensures
        open ==> covered && accounted && forall|at: int| at <= barrier.end ==> at <= limit && at < barrier.next_base,
{
    opens(barrier, limit, covered, accounted)
}

}
