//! Laws of the cut that a typed read answers at, beyond the contracts.

use vstd::prelude::*;

use rtdb_value::coord::Cut as Basis;

use crate::bound::ReplicaRead;
use crate::cut_step::{TypedCut, can_be_recorded, page_end_at_birth, standing_incarnation, tip_answers};

verus! {

// LAW: the sweep can reach a closure instant exactly when the cut or the keeper witnessed it.
pub fn a_counter_closes_only_on_authenticated_time(cut: i64, witness: Option<i64>, close: i64) {
    let floor = crate::cut_step::counter_floor(cut, witness);
    assert(close <= floor <==> (close <= cut || (witness matches Some(lower) && close <= lower)));
}

// LAW: requesting an idle advance preserves the selected cut, whatever the first pending wake.
pub fn a_pending_page_asks_from_its_own_cut(version: u64, first: i64, second: i64) {
    let a = crate::cut_step::counter_refresh(version, Some(first));
    let b = crate::cut_step::counter_refresh(version, Some(second));
    assert(a == b && b == Some(version));
}


// LAW: a replica answers no read from a head below the cut that bounds it, and none at another position than the one named.
pub fn a_replica_read_keeps_its_bound(read: ReplicaRead, until: u64, shown: u64) {
    let through = read.applied_through();
    let at = TypedCut::of_replica(read, until);
    assert(at.holds() == Some(through));
    if let Some(position) = at.exact() {
        assert(position == through);
    }
}

// LAW: a certified read holds every commit acknowledged before it: the writer certified a cut at or past that commit, and
// the replica answers at exactly that cut.
pub fn a_certified_read_misses_no_acknowledged_commit(certified: Basis, until: u64, acknowledged: u64)
    requires acknowledged <= certified.version.0,
{
    let at = TypedCut::of_replica(ReplicaRead::from_read_index(certified), until);
    let answered = at.exact();
    assert(answered == Some(certified.version.0));
}

// LAW: every change of a page with evidence lies on one side of the birth of its database.
pub fn a_page_has_changes_of_one_side(born: u64, after: u64, within_commit: bool, change: u64)
    requires change > after || (within_commit && change == after),
{
    match page_end_at_birth(Some(born), after, within_commit) {
        Some(end) => assert(change <= end ==> change <= born),
        None => assert(change > born),
    }
}

// LAW: a predecessor that a restore undid authorizes no reservation.
pub fn an_undone_predecessor_authorizes_nothing(covered: bool, then: u64, now: u64)
    requires then < now,
{
    let incarnation = standing_incarnation(covered, then, now);
    assert(incarnation is None);
}

// LAW: an erase that was acknowledged before the head was confirmed is never denied.
pub fn an_acknowledged_erase_is_not_denied(erased: u64, confirmed: u64)
    requires 1 <= erased <= confirmed,
{
    let possible = can_be_recorded(erased, confirmed);
    assert(possible);
}

// LAW: a held signature answers only for versions that it signs.
pub fn a_held_tip_signs_what_it_answers_for(held: Option<u64>, covers: u64) {
    if tip_answers(held, covers) {
        assert(held is Some && covers <= held->0);
    }
}

}
