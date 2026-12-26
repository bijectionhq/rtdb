//! Composition laws for the decisions that the production callers use.

use crate::adapter_changes_w29_step::{compared_from, undone, undone_at};
use crate::decision::{Observation, observe, swept};
use crate::fence_evidence_w29_step::{names_fork, order_stands, resolves};
use crate::submission_w29_step::{Seal, gives_way, spent};
use vstd::prelude::*;

verus! {

/// A cursor that moved to the root of its birth is not moved again.
proof fn a_comparison_starts_once(after: u64, inherited: Option<u64>, root: Option<u64>)
    ensures
        compared_from(compared_from(after, inherited, root), inherited, root) == compared_from(after, inherited, root),
{
}

/// Of two restores where the second cut at or above the record of the first, no erase is of both intervals.
proof fn no_erase_is_undone_twice(at: u64, cap: u64, record: u64, later: u64, last: u64)
    requires undone(at, cap, record), record <= later,
    ensures !undone(at, later, last),
{
}

/// A restore that cut lower undid every erase that one with a higher cut and the same record did.
proof fn a_lower_cut_undoes_no_less(at: u64, low: u64, cap: u64, record: u64)
    requires undone(at, cap, record), low <= cap,
    ensures undone(at, low, record),
{
}

/// An erase at the cut itself is not undone, and one at the record is unless the interval is empty.
fn the_cut_stands_and_the_record_does_not(cap: u64, record: u64) {
    let at_cut = undone_at(cap, cap, record);
    let at_record = undone_at(record, cap, record);
    assert(!at_cut);
    assert(at_record <==> cap < record);
}

/// A resolution of the exact target and an order with its own digests say the same of the fork that they name.
fn a_resolution_and_an_order_name_one_fork(same: bool, no_parent: bool, no_child: bool) {
    let fork = names_fork(same, no_parent, no_child);
    let resolved = resolves(true, fork);
    let stands = order_stands(false, false, fork, true);
    assert(resolved == stands);
    assert(same ==> !resolved);
}

/// No reason seals a group both because it is spent and because it gives way.
fn a_seal_has_one_kind(admitted: usize, limit: usize, full: bool, barrier: bool, refresh: bool, idle: bool, control: bool, expiry: bool) {
    let ended = spent(admitted, limit, full, barrier);
    let waits = gives_way(refresh, idle, control, expiry);
    assert(ended == Some(Seal::Barrier) ==> !full);
    assert(ended is Some && waits is Some ==> ended != waits);
}

/// A partition that is no longer served is told as departed once it is swept or still owes a read, and is quiet until then.
fn a_departure_needs_evidence(left: bool, owed: bool) {
    let whole = swept(left, owed);
    let seen = observe(Some(false), false, whole, owed);
    assert(seen is Departed <==> owed || !left);
    assert(!(seen is Read));
}

}
