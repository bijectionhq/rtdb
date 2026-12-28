//! Amounts by key, and what they come to together.
//!
//! An account that lists what each owner holds is kept right by one fact: a change of one key changes the total by just that
//! much. [`give`] and [`take`] say it of the map that they change, so a caller proves its own law from two sums and never
//! walks the map.
//!
//! The premise of all three functions is that keys that compare equal are one key. It is shown for a number by
//! [`numbers_are_orderly`], and for byte strings and texts by `byte_order_keys` and `text_order`.
//!
//! `verification/verus/bound_account` mounts this file.

#![allow(unexpected_cfgs)]

use std::collections::BTreeMap;

#[cfg(verus_keep_ghost)]
use crate::algebra::fold::{sum, sum_from_the_front, sums_join};
#[cfg(verus_keep_ghost)]
use vstd::{laws_cmp::{obeys_cmp, obeys_cmp_concrete_eq}, prelude::*, std_specs::btree::*};

#[cfg(verus_keep_ghost)]
verus! {

broadcast use {
    lemma_btree_map_get_ensures_if_obeys_cmp_concrete_eq,
    lemma_btree_map_insert_ensures_if_obeys_cmp_concrete_eq,
    lemma_btree_map_remove_ensures_if_obeys_cmp_concrete_eq,
};

/// The order of the keys is lawful, and keys that compare equal are one key.
pub open spec fn orderly<K: Ord>() -> bool { obeys_cmp::<K>() && obeys_cmp_concrete_eq::<K>() }

/// The keys have such an order, and the map was built under it.
pub open spec fn stands<K: Ord>(map: &BTreeMap<K, u64>) -> bool { orderly::<K>() && btree_map_inv(map) }

/// What the map says of `key`. A key that it does not have holds nothing.
pub open spec fn held<K>(map: Map<K, u64>, key: K) -> int {
    if map.contains_key(key) { map[key] as int } else { 0 }
}

pub open spec fn amounts<K>(map: Map<K, u64>, keys: Seq<K>) -> Seq<u64> {
    Seq::new(keys.len(), |i: int| map[keys[i]])
}

/// What all keys hold together.
pub open spec fn total<K>(map: Map<K, u64>) -> int { sum(amounts(map, map.dom().to_seq())) as int }

pub proof fn numbers_are_orderly()
    ensures orderly::<u64>(),
{
    reveal(obeys_cmp);
    reveal(vstd::laws_cmp::obeys_cmp_partial_ord);
    reveal(vstd::laws_cmp::obeys_cmp_ord);
    reveal(obeys_cmp_concrete_eq);
}

/// A listing without the entry at `at` lists every other key once.
proof fn one_leaves_the_listing<K>(keys: Seq<K>, at: int)
    requires keys.no_duplicates(), 0 <= at < keys.len(),
    ensures
        keys.remove(at).no_duplicates(),
        keys.remove(at).len() == keys.len() - 1,
        keys.remove(at).to_set() == keys.to_set().remove(keys[at]),
{
    let rest = keys.remove(at);
    keys.remove_ensures(at);
    keys.to_set_ensures();
    rest.to_set_ensures();
    assert forall|i: int| 0 <= i < rest.len() implies #[trigger] rest[i] == keys[if i < at { i } else { i + 1 }] by {}
    assert forall|i: int, j: int| 0 <= i < rest.len() && 0 <= j < rest.len() && i != j implies rest[i] != rest[j] by {
        let (p, q) = (if i < at { i } else { i + 1 }, if j < at { j } else { j + 1 });
        assert(rest[i] == keys[p] && rest[j] == keys[q] && p != q);
    }
    let bare = keys.to_set().remove(keys[at]);
    assert forall|key: K| rest.to_set().contains(key) == bare.contains(key) by {
        if rest.contains(key) {
            let i = choose|i: int| 0 <= i < rest.len() && rest[i] == key;
            let p = if i < at { i } else { i + 1 };
            assert(keys[p] == key && p != at);
            assert(keys.contains(key));
        }
        if keys.contains(key) && key != keys[at] {
            let p = choose|p: int| 0 <= p < keys.len() && keys[p] == key;
            let i = if p < at { p } else { p - 1 };
            assert(rest[i] == key);
            assert(rest.contains(key));
        }
    }
    assert(rest.to_set() =~= bare);
}

proof fn one_leaves_the_sum<K>(map: Map<K, u64>, keys: Seq<K>, at: int)
    requires 0 <= at < keys.len(),
    ensures sum(amounts(map, keys)) == map[keys[at]] + sum(amounts(map, keys.remove(at))),
{
    let all = amounts(map, keys);
    let (front, back) = (all.take(at), all.skip(at));
    sums_join(front, back);
    assert(front + back =~= all);
    sum_from_the_front(back);
    sums_join(front, back.skip(1));
    assert(front + back.skip(1) =~= amounts(map, keys.remove(at)));
}

/// The order in which keys are listed does not count.
proof fn listings_agree<K>(map: Map<K, u64>, left: Seq<K>, right: Seq<K>)
    requires left.no_duplicates(), right.no_duplicates(), left.to_set() == right.to_set(),
    ensures sum(amounts(map, left)) == sum(amounts(map, right)),
    decreases left.len(),
{
    left.to_set_ensures();
    right.to_set_ensures();
    if left.len() == 0 {
        if right.len() > 0 {
            assert(right.to_set().contains(right[0]));
            assert(left.contains(right[0]));
        }
        assert(amounts(map, left) =~= amounts(map, right));
    } else {
        let from = left.len() - 1;
        assert(left.to_set().contains(left[from]));
        assert(right.contains(left[from]));
        let at = choose|at: int| 0 <= at < right.len() && right[at] == left[from];
        one_leaves_the_sum(map, left, from);
        one_leaves_the_sum(map, right, at);
        one_leaves_the_listing(left, from);
        one_leaves_the_listing(right, at);
        listings_agree(map, left.remove(from), right.remove(at));
    }
}

/// Any listing of the keys comes to the total.
pub proof fn any_listing_totals<K>(map: Map<K, u64>, keys: Seq<K>)
    requires keys.no_duplicates(), keys.to_set() == map.dom(),
    ensures total(map) == sum(amounts(map, keys)),
{
    map.dom().lemma_to_seq_to_set_id();
    map.dom().lemma_to_seq_no_duplicates();
    listings_agree(map, map.dom().to_seq(), keys);
}

pub proof fn nothing_totals_nothing<K>()
    ensures total(Map::<K, u64>::empty()) == 0,
{
    let map = Map::<K, u64>::empty();
    assert(map.dom() =~= Set::empty());
    map.dom().lemma_to_seq_len();
    assert(amounts(map, map.dom().to_seq()).len() == 0);
}

/// Without a key the rest totals less by what the key held, and no key holds more than all of them.
pub proof fn a_key_leaves<K>(map: Map<K, u64>, key: K)
    ensures
        total(map.remove(key)) == total(map) - held(map, key),
        0 <= held(map, key) <= total(map),
{
    let bare = map.remove(key);
    if map.contains_key(key) {
        let keys = map.dom().to_seq();
        map.dom().lemma_to_seq_to_set_id();
        map.dom().lemma_to_seq_no_duplicates();
        keys.to_set_ensures();
        assert(keys.contains(key));
        let at = choose|at: int| 0 <= at < keys.len() && keys[at] == key;
        let rest = keys.remove(at);
        one_leaves_the_sum(map, keys, at);
        one_leaves_the_listing(keys, at);
        assert(bare.dom() =~= map.dom().remove(key));
        any_listing_totals(bare, rest);
        rest.to_set_ensures();
        assert forall|i: int| 0 <= i < rest.len() implies map[#[trigger] rest[i]] == bare[rest[i]] by {
            assert(rest.to_set().contains(rest[i]));
        }
        assert(amounts(bare, rest) =~= amounts(map, rest));
    } else {
        assert(bare =~= map);
    }
}

/// With a key set to `amount` the total changes by what that key gains.
pub proof fn a_key_is_set<K>(map: Map<K, u64>, key: K, amount: u64)
    ensures total(map.insert(key, amount)) == total(map) - held(map, key) + amount,
{
    let set = map.insert(key, amount);
    a_key_leaves(map, key);
    a_key_leaves(set, key);
    assert(set.remove(key) =~= map.remove(key));
}

}

/// What `key` holds.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures stands(map) ==> out == held(map@, *key)))]
pub fn held_at<K: Ord>(map: &BTreeMap<K, u64>, key: &K) -> u64 {
    match map.get(key) {
        Some(amount) => *amount,
        None => 0,
    }
}

/// Adds `amount` to what `key` holds. A gift of nothing lists no key.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        stands(old(map)),
        held(old(map)@, key) + amount <= u64::MAX,
    ensures
        stands(final(map)),
        held(final(map)@, key) == held(old(map)@, key) + amount,
        total(final(map)@) == total(old(map)@) + amount,
        final(map)@.remove(key) == old(map)@.remove(key),
        amount == 0 ==> final(map)@ == old(map)@,
))]
pub fn give<K: Ord + Copy>(map: &mut BTreeMap<K, u64>, key: K, amount: u64) {
    if amount == 0 { return; }
    let next = held_at(map, &key) + amount;
    map.insert(key, next);
    #[cfg(verus_keep_ghost)]
    proof! {
        a_key_is_set(old(map)@, key, next);
        assert(map@.remove(key) =~= old(map)@.remove(key));
    }
}

/// Takes `amount` from what `key` holds, as far as that goes. A key that is left with nothing goes.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures
        stands(old(map)) ==> {
            let left = held(old(map)@, key) - amount;
            &&& stands(final(map))
            &&& held(final(map)@, key) == if left > 0 { left } else { 0 }
            &&& left <= 0 ==> !final(map)@.contains_key(key)
            &&& total(final(map)@) == total(old(map)@) - held(old(map)@, key) + held(final(map)@, key)
            &&& final(map)@.remove(key) == old(map)@.remove(key)
        },
))]
pub fn take<K: Ord + Copy>(map: &mut BTreeMap<K, u64>, key: K, amount: u64) {
    let listed = match map.get(&key) {
        Some(held) => Some(*held),
        None => None,
    };
    if let Some(held) = listed {
        if held <= amount {
            map.remove(&key);
        } else {
            map.insert(key, held - amount);
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        if stands(old(map)) {
            a_key_leaves(old(map)@, key);
            if let Some(held) = listed {
                if held > amount { a_key_is_set(old(map)@, key, (held - amount) as u64); }
            }
            assert(map@.remove(key) =~= old(map)@.remove(key));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_gift_and_a_taking_move_one_key() {
        let mut map = BTreeMap::from([(3_u64, 5_u64)]);
        give(&mut map, 4, 0);
        assert_eq!(map, BTreeMap::from([(3, 5)]), "a gift of nothing lists no key");
        give(&mut map, 4, 2);
        give(&mut map, 3, 1);
        assert_eq!((held_at(&map, &3), held_at(&map, &4), held_at(&map, &5)), (6, 2, 0));
        take(&mut map, 3, 4);
        take(&mut map, 5, 9);
        assert_eq!(map, BTreeMap::from([(3, 2), (4, 2)]));
        take(&mut map, 3, 2);
        take(&mut map, 4, 9);
        assert_eq!(map, BTreeMap::new(), "a key that is left with nothing goes");
    }

    #[test]
    #[should_panic(expected = "overflow")]
    fn a_gift_past_the_greatest_amount_stops() {
        give(&mut BTreeMap::from([(1_u8, u64::MAX)]), 1, 1);
    }
}
