//! One side of a live join says how many copies of a row stand under a key, and whether any row does.

use std::collections::BTreeMap;

use vstd::{laws_cmp::obeys_cmp, prelude::*, std_specs::btree::*};

use crate::{bags::copies, comparison::{comparison, same}, counts::Refusal, keyed_bags::{Taken, bag_of, copies_at, has, sound, take}, lookup::{at, stands}};

verus! {

/// KEYED-BAGS-1. A side without rows is sound, and holds no copy under any key.
pub(crate) fn a_side_begins_empty<K: Ord, R: Ord>() -> (out: BTreeMap<K, BTreeMap<R, i64>>)
    requires obeys_cmp::<K>(), obeys_cmp::<R>(),
    ensures sound(&out), forall|key: K, row: R| #[trigger] copies_at(out@, key, row) == 0,
{
    let out = BTreeMap::new();
    proof { assert(stands(&out)); }
    out
}

/// KEYED-BAGS-2. A row that comes and leaves again leaves every count under every key as it was, and tells of its key at the end
/// what it told at the start.
pub(crate) fn a_row_that_leaves_leaves_no_partner<K: Ord, R: Ord>(
    held: &mut BTreeMap<K, BTreeMap<R, i64>>, key: K, row: R, again: (K, R), delta: i64,
) -> (out: Result<bool, Refusal>)
    requires sound(old(held)), delta > 0, same(key, again.0), same(row, again.1),
    ensures
        sound(final(held)),
        out is Ok ==> forall|other: K, peer: R| #[trigger] copies_at(final(held)@, other, peer) == copies_at(old(held)@, other, peer),
        out matches Ok(partner) ==> partner == has(old(held)@, key),
{
    proof { comparison::<K>(); comparison::<R>(); }
    let ghost start = held@;
    let came = take(held, key, row, delta)?;
    let ghost between = held@;
    let _ = take(held, again.0, again.1, -delta)?;
    proof {
        assert forall|other: K, peer: R| #[trigger] copies_at(held@, other, peer) == copies_at(start, other, peer) by {
            assert(copies_at(between, other, peer) == copies_at(start, other, peer)
                + if same(key, other) && same(row, peer) { delta as int } else { 0 });
            if same(key, other) { assert(same(again.0, key)); assert(same(again.0, other)); }
            if same(again.0, other) { assert(same(key, other)); }
            if same(row, peer) { assert(same(again.1, row)); assert(same(again.1, peer)); }
            if same(again.1, peer) { assert(same(row, peer)); }
        }
    }
    Ok(came.key.0)
}

/// KEYED-BAGS-3. What a change tells of its row: it was there before if it had a copy, and is there now if one is left.
pub(crate) fn a_change_tells_of_its_row<K: Ord, R: Ord>(held: &mut BTreeMap<K, BTreeMap<R, i64>>, key: K, row: R, delta: i64) -> (out: Option<Taken>)
    requires sound(old(held)), delta != 0,
    ensures out matches Some(taken) ==> {
        &&& taken.row.0 == (copies_at(old(held)@, key, row) > 0)
        &&& taken.row.1 == (copies_at(old(held)@, key, row) + delta > 0)
        &&& taken.key.1 == has(final(held)@, key)
    },
{
    match take(held, key, row, delta) {
        Ok(taken) => Some(taken),
        Err(_) => None,
    }
}

}
