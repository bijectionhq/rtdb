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
pub(crate) fn a_barrier_stays_behind_the_checkpoint(barrier: Barrier, limit: u64, covered: bool, accounted: bool) -> (open: bool)
    ensures
        open ==> covered && accounted && forall|at: int| at <= barrier.end ==> at <= limit && at < barrier.next_base,
{
    opens(barrier, limit, covered, accounted)
}

/// A parked segment is told as there only if its keepers gave its records, and as dropped only with its tombstone.
pub fn a_parked_segment_is_there_only_if_it_was_given(missing: bool, latest: Key, described: bool) -> (out: Option<Probe>)
    ensures
        out matches Some(probe) ==> (probe is Undropped ==> !missing) && (probe is Dropped ==> latest is Tombstoned),
{
    if undecided(missing, latest) { return None; }
    Some(probed(latest, described))
}

/// The drop of a terminal segment looks before its delete and after it. PREMISE of the driver: a delete whose answer is
/// lost is an error, and never reaches the second look as a success. The end is told only from what a look saw.
pub fn a_drop_ends_only_with_both_tombstones(first: Key, second: Key, port: Port) -> (ended: bool)
    ensures ended ==> !(port is Pending) && (first is Tombstoned || second is Tombstoned),
{
    if let Done::Yes = done(first, port) { return true; }
    match done(second, port) {
        Done::Yes => true,
        Done::NotYet | Done::Unread => false,
    }
}

}
