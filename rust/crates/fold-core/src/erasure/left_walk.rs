//! Which ledger entries the masks left the rows of in the ledger, table by table.
//!
//! "No erase named this row" lets a read show the row. Masks that left rows out can say it only once each entry that the question
//! is about was looked at. [`first_left`] is that question and [`all_left`] the list. The contracts say that neither passes over an
//! entry, and that the list has none twice.
//!
//! Verus area `left_entries`.
#![allow(unexpected_cfgs)]

use std::collections::{BTreeMap, BTreeSet};

use {rtdb_storage_encoding::id::TableRef, rtdb_value::timestamp::Timestamp};
#[cfg(verus_keep_ghost)]
use vstd::{laws_cmp::obeys_cmp, prelude::*, std_specs::{btree::*, iter::IteratorSpec}};

#[cfg(verus_keep_ghost)]
use super::join_step::{met, one_more_is_met, pairs_walk, walks};

/// Why masks cannot say which rows of a table are erased: they left the rows of this entry in the ledger. It is no "none", so
/// whoever asked either reads the ledger first or takes it that the entry may name the row.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct LeftInLedger {
    pub issuer: [u8; 16],
    pub position: u64,
}

/// What masks keep of a table's rows that they left in the ledger.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct LeftOut {
    /// The latest `t_e` among the entries.
    pub(super) t_e: Timestamp,
    pub(super) positions: BTreeSet<u64>,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for LeftOut {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.t_e == Timestamp(0), out.positions@ == Set::<u64>::empty(), btree_set_inv(&out.positions),
    ))]
    fn default() -> Self { Self { t_e: Timestamp(0), positions: BTreeSet::new() } }
}

/// The issuer of an entry, and a table of which it names rows.
pub(super) type LeftKey = ([u8; 16], TableRef);

#[cfg(verus_keep_ghost)]
verus! {

broadcast use axiom_key_obeys_cmp_spec_meaning;

/// The map and its sets were built under a lawful order.
pub(super) open spec fn orderly(held: &BTreeMap<LeftKey, LeftOut>) -> bool {
    &&& obeys_cmp::<LeftKey>() && obeys_cmp::<u64>() && btree_map_inv(held)
    &&& forall|key: LeftKey| #[trigger] held@.contains_key(key) ==> btree_set_inv(&held@[key].positions)
}

/// The rows that the entry at `position` names of a table are left in the ledger.
pub(super) open spec fn lies(held: Map<LeftKey, LeftOut>, key: LeftKey, position: u64) -> bool {
    held.contains_key(key) && held[key].positions@.contains(position)
}

/// The entry of the list is the one at `position` of the issuer, for the table.
pub(super) open spec fn tells(entry: (&TableRef, LeftInLedger), key: LeftKey, position: u64) -> bool {
    *entry.0 == key.1 && entry.1 == (LeftInLedger { issuer: key.0, position })
}

/// A part of the list has this entry.
pub(super) open spec fn listed_from(list: Seq<(&TableRef, LeftInLedger)>, from: int, key: LeftKey, position: u64) -> bool {
    exists|i: int| from <= i < list.len() && tells(#[trigger] list[i], key, position)
}

/// No two entries of the list, from `from` on, are one.
pub(super) open spec fn each_once(list: Seq<(&TableRef, LeftInLedger)>, from: int) -> bool {
    forall|i: int, j: int| from <= i < j < list.len() ==> !(*(#[trigger] list[i]).0 == *(#[trigger] list[j]).0 && list[i].1 == list[j].1)
}

/// A walk of a set meets each item, and each once.
proof fn items_walk(all: Seq<&u64>, items: Set<u64>)
    requires all.unref().to_set() == items,
    ensures
        forall|k: int| 0 <= k < all.len() ==> items.contains(*(#[trigger] all[k])),
        forall|item: u64| #[trigger] items.contains(item) ==> exists|k: int| 0 <= k < all.len() && *(#[trigger] all[k]) == item,
{
    all.unref().to_set_ensures();
    assert forall|k: int| 0 <= k < all.len() implies items.contains(*(#[trigger] all[k])) by {
        assert(all.unref()[k] == *all[k]);
    }
    assert forall|item: u64| #[trigger] items.contains(item) implies exists|k: int| 0 <= k < all.len() && *(#[trigger] all[k]) == item by {
        assert(all.unref().contains(item));
        let k = choose|k: int| 0 <= k < all.unref().len() && all.unref()[k] == item;
        assert(*all[k] == item);
    }
}

}

/// A table whose rows stayed in the ledger still carries the latest admission of any of its erases.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 >= held.0, out.0 >= incoming.0,
        out == held || out == incoming,
))]
pub(super) fn latest_erase(held: Timestamp, incoming: Timestamp) -> Timestamp {
    if incoming.0 > held.0 { incoming } else { held }
}

/// Recording an entry is idempotent and preserves every other position.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires btree_set_inv(old(positions)),
    ensures
        btree_set_inv(final(positions)),
        final(positions)@ == old(positions)@.insert(position),
))]
fn record_position(positions: &mut BTreeSet<u64>, position: u64) {
    #[cfg(verus_keep_ghost)]
    proof! {
        broadcast use vstd::laws_cmp::group_laws_cmp;
        assert(obeys_cmp::<u64>() && vstd::laws_cmp::obeys_cmp_concrete_eq::<u64>());
    }
    let _added = positions.insert(position);
    #[cfg(verus_keep_ghost)]
    proof! { lemma_btree_set_insert_ensures_if_obeys_cmp_concrete_eq(old(positions), positions, position, _added); }
}

/// The entries left in the ledger by either reading, for the same issuer and table.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires btree_set_inv(old(held)), btree_set_inv(more),
    ensures
        btree_set_inv(final(held)),
        forall|p: u64| #[trigger] final(held)@.contains(p) <==> old(held)@.contains(p) || more@.contains(p),
))]
fn join_positions(held: &mut BTreeSet<u64>, more: &BTreeSet<u64>) {
    #[cfg(verus_keep_ghost)]
    proof! {
        broadcast use vstd::laws_cmp::group_laws_cmp;
        assert(obeys_cmp::<u64>());
    }
    let walk = more.iter();
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost all = walk.remaining(); }
    #[cfg(verus_keep_ghost)]
    proof! { items_walk(all, more@); }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq() == all, btree_set_inv(&*held), all.unref().to_set() == more@,
            forall|k: int| 0 <= k < all.len() ==> more@.contains(*(#[trigger] all[k])),
            forall|p: u64| #[trigger] held@.contains(p) ==> old(held)@.contains(p) || more@.contains(p),
            forall|p: u64| #[trigger] old(held)@.contains(p) ==> held@.contains(p),
            forall|k: int| 0 <= k < iter.index@ ==> held@.contains(*(#[trigger] all[k])),
    ))]
    for position in walk {
        #[cfg(verus_keep_ghost)]
        proof! { assert(*all[iter.index@ as int] == *position); }
        record_position(held, *position);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        items_walk(all, more@);
        assert forall|p: u64| #[trigger] more@.contains(p) implies held@.contains(p) by {
            let k = choose|k: int| 0 <= k < all.len() && *(#[trigger] all[k]) == p;
            assert(held@.contains(*all[k]));
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl LeftOut {
    /// A repeated position still contributes its erase time.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires btree_set_inv(&old(self).positions),
        ensures
            btree_set_inv(&final(self).positions),
            final(self).positions@ == old(self).positions@.insert(position),
            final(self).t_e.0 == if old(self).t_e.0 < time.0 { time.0 } else { old(self).t_e.0 },
    ))]
    pub(super) fn record_entry(&mut self, position: u64, time: Timestamp) {
        self.t_e = latest_erase(self.t_e, time);
        record_position(&mut self.positions, position);
    }

    /// Two readings of the same issuer and table keep every position and the latest erase time.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires btree_set_inv(&old(self).positions), btree_set_inv(&more.positions),
        ensures
            btree_set_inv(&final(self).positions),
            forall|p: u64| #[trigger] final(self).positions@.contains(p)
                <==> old(self).positions@.contains(p) || more.positions@.contains(p),
            final(self).t_e.0 == if old(self).t_e.0 < more.t_e.0 { more.t_e.0 } else { old(self).t_e.0 },
    ))]
    pub(super) fn join_entries(&mut self, more: &Self) {
        self.t_e = latest_erase(self.t_e, more.t_e);
        join_positions(&mut self.positions, &more.positions);
    }
}

/// The first of the positions that the question is about.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        obeys_cmp::<u64>(), btree_set_inv(positions),
        forall|of: &TableRef, left: LeftInLedger| #[trigger] call_requires(*asks, (of, left)),
    ensures
        out matches Some(left) ==> left.issuer == issuer && positions@.contains(left.position) && call_ensures(*asks, (table, left), true),
        out is None ==> forall|position: u64| #[trigger] positions@.contains(position)
            ==> call_ensures(*asks, (table, LeftInLedger { issuer, position }), false),
))]
fn first_position<F: Fn(&TableRef, LeftInLedger) -> bool>(
    positions: &BTreeSet<u64>, issuer: [u8; 16], table: &TableRef, asks: &F,
) -> Option<LeftInLedger> {
    let walk = positions.iter();
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost all = walk.remaining(); }
    #[cfg(verus_keep_ghost)]
    proof! { items_walk(all, positions@); }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq() == all, forall|k: int| 0 <= k < all.len() ==> positions@.contains(*(#[trigger] all[k])),
            forall|of: &TableRef, left: LeftInLedger| #[trigger] call_requires(*asks, (of, left)),
            forall|k: int| 0 <= k < iter.index@ ==> call_ensures(*asks, (table, LeftInLedger { issuer, position: *(#[trigger] all[k]) }), false),
    ))]
    for position in walk {
        #[cfg(verus_keep_ghost)]
        proof! { assert(*all[iter.index@ as int] == *position); }
        let left = LeftInLedger { issuer, position: *position };
        if (*asks)(table, left) { return Some(left); }
    }
    None
}

/// An entry that the question is about and whose rows were left in the ledger. `None` only where the answer to the question is
/// "no" for every such entry of every table.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires orderly(held), forall|of: &TableRef, left: LeftInLedger| #[trigger] call_requires(asks, (of, left)),
    ensures
        out matches Some(left) ==> exists|key: LeftKey| #[trigger] lies(held@, key, left.position) && key.0 == left.issuer
            && call_ensures(asks, (&key.1, left), true),
        out is None ==> forall|key: LeftKey, position: u64| #[trigger] lies(held@, key, position)
            ==> call_ensures(asks, (&key.1, LeftInLedger { issuer: key.0, position }), false),
))]
pub(super) fn first_left<F: Fn(&TableRef, LeftInLedger) -> bool>(held: &BTreeMap<LeftKey, LeftOut>, asks: F) -> Option<LeftInLedger> {
    let walk = held.iter();
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost all = walk.remaining(); }
    #[cfg(verus_keep_ghost)]
    proof! { pairs_walk(all, held@); }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq() == all, walks(all, held@), orderly(held),
            forall|of: &TableRef, left: LeftInLedger| #[trigger] call_requires(asks, (of, left)),
            forall|key: LeftKey, position: u64| #[trigger] lies(held@, key, position) && met(all, iter.index@ as int, key)
                ==> call_ensures(asks, (&key.1, LeftInLedger { issuer: key.0, position }), false),
    ))]
    for (key, left) in walk {
        #[cfg(verus_keep_ghost)]
        proof! {
            one_more_is_met(all, iter.index@ as int);
            assert(*all[iter.index@ as int].0 == *key);
            assert(held@.contains_key(*key) && held@[*key] == *left);
        }
        let found = first_position(&left.positions, key.0, &key.1, &asks);
        if let Some(entry) = found {
            #[cfg(verus_keep_ghost)]
            proof! { assert(lies(held@, *key, entry.position)); }
            return Some(entry);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|other: LeftKey, position: u64|
                #[trigger] lies(held@, other, position) && met(all, iter.index@ as int + 1, other)
                implies call_ensures(asks, (&other.1, LeftInLedger { issuer: other.0, position }), false) by {
                if !met(all, iter.index@ as int, other) { assert(left.positions@.contains(position)); }
            }
        }
    }
    None
}

/// Lists the positions of one issuer and table.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires obeys_cmp::<u64>(), btree_set_inv(positions),
    ensures
        final(list)@.len() >= old(list)@.len(),
        forall|i: int| 0 <= i < old(list)@.len() ==> #[trigger] final(list)@[i] == old(list)@[i],
        forall|i: int| old(list)@.len() <= i < final(list)@.len() ==> *(#[trigger] final(list)@[i]).0 == *table
            && final(list)@[i].1.issuer == issuer && positions@.contains(final(list)@[i].1.position),
        forall|position: u64| #[trigger] positions@.contains(position)
            ==> listed_from(final(list)@, old(list)@.len() as int, (issuer, *table), position),
        each_once(final(list)@, old(list)@.len() as int),
))]
fn list_positions<'t>(list: &mut Vec<(&'t TableRef, LeftInLedger)>, positions: &BTreeSet<u64>, issuer: [u8; 16], table: &'t TableRef) {
    let walk = positions.iter();
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost all = walk.remaining(); let ghost was = list@; }
    #[cfg(verus_keep_ghost)]
    proof! { items_walk(all, positions@); }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq() == all, all.no_duplicates(), forall|k: int| 0 <= k < all.len() ==> positions@.contains(*(#[trigger] all[k])),
            list@.len() == was.len() + iter.index@,
            forall|i: int| 0 <= i < was.len() ==> #[trigger] list@[i] == was[i],
            forall|i: int| was.len() <= i < list@.len() ==> *(#[trigger] list@[i]).0 == *table && list@[i].1.issuer == issuer
                && list@[i].1.position == *all[i - was.len()],
    ))]
    for position in walk {
        #[cfg(verus_keep_ghost)]
        proof! { assert(*all[iter.index@ as int] == *position); }
        list.push((table, LeftInLedger { issuer, position: *position }));
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|position: u64| #[trigger] positions@.contains(position)
            implies listed_from(list@, was.len() as int, (issuer, *table), position) by {
            let k = choose|k: int| 0 <= k < all.len() && *(#[trigger] all[k]) == position;
            assert(tells(list@[was.len() + k], (issuer, *table), position));
        }
        assert forall|i: int, j: int| was.len() <= i < j < list@.len()
            implies !(*(#[trigger] list@[i]).0 == *(#[trigger] list@[j]).0 && list@[i].1 == list@[j].1) by {
            assert(all[i - was.len()] != all[j - was.len()]);
        }
    }
}

/// Each entry whose rows of a table were left in the ledger, with the table. Every one is listed, and each once.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires orderly(held),
    ensures
        forall|key: LeftKey, position: u64| #[trigger] lies(held@, key, position) ==> listed_from(out@, 0, key, position),
        forall|i: int| 0 <= i < out@.len() ==> lies(held@, ((#[trigger] out@[i]).1.issuer, *out@[i].0), out@[i].1.position),
        each_once(out@, 0),
))]
pub(super) fn all_left(held: &BTreeMap<LeftKey, LeftOut>) -> Vec<(&TableRef, LeftInLedger)> {
    let walk = held.iter();
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost all = walk.remaining(); }
    #[cfg(verus_keep_ghost)]
    proof! { pairs_walk(all, held@); }
    let mut list: Vec<(&TableRef, LeftInLedger)> = Vec::new();
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq() == all, all.no_duplicates(), walks(all, held@), orderly(held),
            forall|key: LeftKey, position: u64| #[trigger] lies(held@, key, position) && met(all, iter.index@ as int, key)
                ==> listed_from(list@, 0, key, position),
            forall|i: int| 0 <= i < list@.len() ==> {
                &&& lies(held@, ((#[trigger] list@[i]).1.issuer, *list@[i].0), list@[i].1.position)
                &&& met(all, iter.index@ as int, (list@[i].1.issuer, *list@[i].0))
            },
            each_once(list@, 0),
    ))]
    for (key, left) in walk {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost was = list@; }
        #[cfg(verus_keep_ghost)]
        proof! {
            one_more_is_met(all, iter.index@ as int);
            assert(*all[iter.index@ as int].0 == *key);
            assert(held@.contains_key(*key) && held@[*key] == *left);
        }
        list_positions(&mut list, &left.positions, key.0, &key.1);
        #[cfg(verus_keep_ghost)]
        proof! {
            let next = iter.index@ as int;
            assert(*key == (key.0, key.1));
            if met(all, next, *key) {
                let k = choose|k: int| 0 <= k < next && *(#[trigger] all[k]).0 == *key;
                assert(held@.contains_key(*all[k].0));
                assert(all[k] == all[next]);
                assert(false);
            }
            assert forall|other: LeftKey, position: u64| #[trigger] lies(held@, other, position) && met(all, next + 1, other)
                implies listed_from(list@, 0, other, position) by {
                if met(all, next, other) {
                    let i = choose|i: int| 0 <= i < was.len() && tells(#[trigger] was[i], other, position);
                    assert(list@[i] == was[i]);
                } else {
                    assert(left.positions@.contains(position));
                    let i = choose|i: int| was.len() <= i < list@.len() && tells(#[trigger] list@[i], *key, position);
                    assert(tells(list@[i], other, position));
                }
            }
            assert forall|i: int| 0 <= i < list@.len() implies {
                &&& lies(held@, ((#[trigger] list@[i]).1.issuer, *list@[i].0), list@[i].1.position)
                &&& met(all, next + 1, (list@[i].1.issuer, *list@[i].0))
            } by {
                if i < was.len() { assert(list@[i] == was[i]); }
            }
            assert forall|i: int, j: int| 0 <= i < j < list@.len()
                implies !(*(#[trigger] list@[i]).0 == *(#[trigger] list@[j]).0 && list@[i].1 == list@[j].1) by {
                if i < was.len() {
                    assert(list@[i] == was[i]);
                    if j < was.len() { assert(list@[j] == was[j]); }
                }
            }
        }
    }
    list
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn every_entry_that_was_left_out_is_asked_about_and_listed_once() {
        let table = |name: &str| TableRef { schema: "public".into(), table: name.into() };
        let left = |positions: &[u64]| LeftOut { t_e: Timestamp(1), positions: positions.iter().copied().collect() };
        let held: BTreeMap<LeftKey, LeftOut> = [
            (([1; 16], table("a")), left(&[3, 5])), (([1; 16], table("b")), left(&[3])), (([2; 16], table("a")), left(&[4])),
        ].into();
        let told: Vec<_> = all_left(&held).into_iter().map(|(of, left)| (of.table.as_str(), left.issuer[0], left.position)).collect();
        assert_eq!(told, [("a", 1, 3), ("a", 1, 5), ("b", 1, 3), ("a", 2, 4)]);
        let at = |name: &str, above: u64| first_left(&held, |of, left| of.table == name && left.position > above).map(|left| left.position);
        assert_eq!((at("a", 0), at("a", 3), at("a", 5), at("b", 0), at("b", 3)), (Some(3), Some(5), None, Some(3), None));
    }
}
