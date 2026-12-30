//! Laws of the cut that a typed read answers at, beyond the contracts.

use vstd::prelude::*;

use rtdb_storage_encoding::coord::Cut as Basis;

use crate::parked_step;
use crate::read_bound::{ReadConsistency, ReplicaRead};
use crate::cut_step::{TypedCut, can_be_recorded, page_end_at_birth, tip_answers};

verus! {

/// A parked head binds the confirmed cut, while a named position stays exact even at zero.
pub fn a_parked_read_keeps_its_position(basis: Basis, position: u64, until: u64) -> (out: (Option<u64>, Option<u64>))
    requires position <= basis.version.0,
    ensures out.0 == Some(basis.version.0), out.1 == Some(position),
{
    let head = ReadConsistency::of(None, None, None);
    let named = ReadConsistency::of(None, Some(position), None);
    let floor = parked_step::minimum(named);
    assert(floor == position);
    let at_head = TypedCut::of_replica(parked_step::bind(head, basis), until);
    let at_position = TypedCut::of_replica(parked_step::bind(named, basis), until);
    assert(at_head is CertifiedApplied && at_position is ExactApplied);
    (at_head.exact(), at_position.exact())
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
