//! What the masks of a chain of ledgers hold, once they are joined.

use crate::byte_order_keys::arrays_are_ordered;
use crate::join_step::{all_lacking, among, at, further, join, joined, lacks, sooner, sound, wider};
use crate::mark_step::EraseMark;
use crate::timestamp::Timestamp;
use std::collections::BTreeMap;
use vstd::{prelude::*, std_specs::btree::btree_map_inv};

verus! {

/// The marks hide the version of `row` at this place.
spec fn hidden(marks: Map<[u8; 16], EraseMark>, row: [u8; 16], time: Timestamp, version: u64, ordinal: u64) -> bool {
    at(marks, row) matches Some(mark) && mark.reaches(time, version, ordinal)
}

/// MASK-JOIN-1: the joined masks hide each version that one of the two hid, and no other.
fn no_mask_is_lost(held: &mut BTreeMap<[u8; 16], EraseMark>, other: &BTreeMap<[u8; 16], EraseMark>)
    requires btree_map_inv(old(held)), btree_map_inv(other),
    ensures forall|row: [u8; 16], time: Timestamp, version: u64, ordinal: u64|
        #[trigger] hidden(final(held)@, row, time, version, ordinal)
            == (hidden(old(held)@, row, time, version, ordinal) || hidden(other@, row, time, version, ordinal)),
{
    proof { arrays_are_ordered::<16>(); }
    let ghost before = held@;
    join(held, other, wider);
    proof {
        assert(joined(held@, before, other@, wider));
        assert forall|row: [u8; 16], time: Timestamp, version: u64, ordinal: u64|
            #[trigger] hidden(held@, row, time, version, ordinal)
                == (hidden(before, row, time, version, ordinal) || hidden(other@, row, time, version, ordinal)) by {
            let kept = at(held@, row);
        }
    }
}

/// `kept` is a deadline that comes no later than `limit`, where there is one.
spec fn no_later(kept: Option<Timestamp>, limit: Option<Timestamp>) -> bool {
    limit matches Some(limit) ==> (kept matches Some(kept) && kept.0 <= limit.0)
}

/// `kept` is a position at or past `least`, where there is one.
spec fn no_shorter(kept: Option<u64>, least: Option<u64>) -> bool {
    least matches Some(least) ==> (kept matches Some(kept) && least <= kept)
}

/// MASK-JOIN-2: a unit that either ledger closed is closed, by the earlier of the two deadlines.
fn a_closed_unit_keeps_its_earliest_deadline(held: &mut BTreeMap<[u8; 32], Timestamp>, other: &BTreeMap<[u8; 32], Timestamp>)
    requires btree_map_inv(old(held)), btree_map_inv(other),
    ensures (forall|unit: [u8; 32]| #![trigger at(final(held)@, unit)] {
        let (kept, ours, theirs) = (at(final(held)@, unit), at(old(held)@, unit), at(other@, unit));
        &&& kept is Some <==> (ours is Some || theirs is Some)
        &&& no_later(kept, ours)
        &&& no_later(kept, theirs)
    }),
{
    proof { arrays_are_ordered::<32>(); }
    let ghost before = held@;
    join(held, other, sooner);
    proof { assert(joined(held@, before, other@, sooner)); }
}

/// MASK-JOIN-3: a ledger is known to have retired as much as either side knew.
fn what_was_retired_stays_retired(held: &mut BTreeMap<[u8; 16], u64>, other: &BTreeMap<[u8; 16], u64>)
    requires btree_map_inv(old(held)), btree_map_inv(other),
    ensures (forall|issuer: [u8; 16]| #![trigger at(final(held)@, issuer)] {
        let (kept, ours, theirs) = (at(final(held)@, issuer), at(old(held)@, issuer), at(other@, issuer));
        &&& no_shorter(kept, ours)
        &&& no_shorter(kept, theirs)
    }),
{
    proof { arrays_are_ordered::<16>(); }
    let ghost before = held@;
    join(held, other, further);
    proof { assert(joined(held@, before, other@, further)); }
}

/// MASK-JOIN-4: after a join the masks lack no unit of the other ledger.
fn a_joined_ledger_is_not_missed(held: &mut BTreeMap<[u8; 32], Timestamp>, other: &BTreeMap<[u8; 32], Timestamp>)
    requires btree_map_inv(old(held)), btree_map_inv(other),
{
    proof { arrays_are_ordered::<32>(); }
    let ghost before = held@;
    join(held, other, sooner);
    let missed = lacks(&*held, other);
    proof {
        assert(joined(held@, before, other@, sooner));
        assert forall|unit: [u8; 32]| #[trigger] other@.contains_key(unit) implies held@.contains_key(unit) by {
            let kept = at(held@, unit);
        }
    }
    assert(!missed);
}

/// MASK-JOIN-5: masks that owe nothing list nothing, and masks that list nothing owe nothing. So the question whether an erase
/// is unresolved and the list of the unresolved ones never differ.
fn the_list_and_the_question_agree(resolved: &BTreeMap<[u8; 16], u64>, family: &BTreeMap<[u8; 16], u64>)
    requires btree_map_inv(resolved), btree_map_inv(family),
{
    proof { arrays_are_ordered::<16>(); }
    let owes = lacks(resolved, family);
    let listed = all_lacking(resolved, family);
    proof {
        if owes {
            let erase = choose|erase: [u8; 16]| #[trigger] family@.contains_key(erase) && !resolved@.contains_key(erase);
            assert(among(listed@, erase, family@[erase]));
        }
        if listed@.len() > 0 { assert(family@.contains_key(*listed@[0].0)); }
    }
    assert(owes == (listed@.len() > 0));
}

}
