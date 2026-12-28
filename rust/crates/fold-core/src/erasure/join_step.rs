//! How two masks become one: every key of either stays, and of two values under one key the wider stays.
//!
//! A mask that is lost here shows an erased version again, and a deadline that moves back lets a read miss an erase for longer.
//! The premise of every contract is that the keys of the map have a lawful order. It holds for bytes and for row ids
//! (`byte_order_keys`, `iid_order` in `rtdb-value`).
//!
//! Verus area `mask_join`.
#![allow(unexpected_cfgs)]

use std::collections::BTreeMap;

use rtdb_storage_encoding::coord::Version;
use rtdb_value::timestamp::Timestamp;
#[cfg(verus_keep_ghost)]
use vstd::{laws_cmp::{obeys_cmp, obeys_cmp_concrete_eq}, prelude::*, std_specs::{btree::*, iter::IteratorSpec}};

use super::mark_step::EraseMark;

#[cfg(verus_keep_ghost)]
verus! {

broadcast use {
    axiom_key_obeys_cmp_spec_meaning,
    lemma_btree_map_get_ensures_if_obeys_cmp_concrete_eq,
    lemma_btree_map_insert_ensures_if_obeys_cmp_concrete_eq,
};

/// Keys that compare equal are one key, and the map was built under a lawful order.
pub open spec fn sound<K: Ord, V>(map: &BTreeMap<K, V>) -> bool {
    obeys_cmp::<K>() && obeys_cmp_concrete_eq::<K>() && btree_map_inv(map)
}

pub open spec fn at<K, V>(map: Map<K, V>, key: K) -> Option<V> { if map.contains_key(key) { Some(map[key]) } else { None } }

/// `kept` is what stays of the value held here and the one that comes. `wins` says of the coming one that it takes the place.
pub open spec fn picked<V, F: Fn(V, V) -> bool>(wins: F, ours: Option<V>, theirs: Option<V>, kept: Option<V>) -> bool {
    match (ours, theirs) {
        (Some(ours), Some(theirs)) => (kept == Some(theirs) && call_ensures(wins, (theirs, ours), true))
            || (kept == Some(ours) && call_ensures(wins, (theirs, ours), false)),
        (Some(ours), None) => kept == Some(ours),
        (None, theirs) => kept == theirs,
    }
}

/// Every key of either map is there, with the value that stays, and no other key.
pub open spec fn joined<K, V, F: Fn(V, V) -> bool>(after: Map<K, V>, ours: Map<K, V>, theirs: Map<K, V>, wins: F) -> bool {
    forall|key: K| #![trigger at(after, key)] picked(wins, at(ours, key), at(theirs, key), at(after, key))
}

/// One of the first `upto` entries of a walk has this key.
pub(super) open spec fn met<K, V>(all: Seq<(&K, &V)>, upto: int, key: K) -> bool { exists|i: int| 0 <= i < upto && *(#[trigger] all[i]).0 == key }

/// The list has this entry.
pub(super) open spec fn among<K, V>(list: Seq<(&K, &V)>, key: K, value: V) -> bool {
    exists|i: int| 0 <= i < list.len() && *(#[trigger] list[i]).0 == key && *list[i].1 == value
}

/// A walk of a map meets each of its entries.
pub(super) open spec fn walks<K, V>(all: Seq<(&K, &V)>, map: Map<K, V>) -> bool {
    &&& forall|k: int| 0 <= k < all.len() ==> map.contains_key(*(#[trigger] all[k]).0) && map[*all[k].0] == *all[k].1
    &&& forall|key: K| #[trigger] map.contains_key(key) ==> met(all, all.len() as int, key)
}

pub(super) proof fn pairs_walk<K, V>(all: Seq<(&K, &V)>, map: Map<K, V>)
    requires
        forall|k: int| 0 <= k < all.len() ==> #[trigger] map.contains_key(*all[k].0) && map[*all[k].0] == *all[k].1,
        forall|key: K| #[trigger] map.contains_key(key) ==> all.contains((&key, &map[key])),
    ensures walks(all, map),
{
    assert forall|k: int| 0 <= k < all.len() implies map.contains_key(*(#[trigger] all[k]).0) && map[*all[k].0] == *all[k].1 by {
        let _ = map.contains_key(*all[k].0);
    }
    assert forall|key: K| #[trigger] map.contains_key(key) implies met(all, all.len() as int, key) by {
        let k = choose|k: int| 0 <= k < all.len() && all[k] == (&key, &map[key]);
        assert(*all[k].0 == key);
    }
}

/// What `now` holds under `key` once the first `upto` entries of the walk of `theirs` are joined into `ours`.
spec fn half_joined<K, V, F: Fn(V, V) -> bool>(
    now: Map<K, V>, ours: Map<K, V>, theirs: Map<K, V>, all: Seq<(&K, &V)>, upto: int, wins: F, key: K,
) -> bool {
    if met(all, upto, key) { picked(wins, at(ours, key), at(theirs, key), at(now, key)) } else { at(now, key) == at(ours, key) }
}

pub(super) proof fn one_more_is_met<K, V>(all: Seq<(&K, &V)>, upto: int)
    requires 0 <= upto < all.len(),
    ensures forall|key: K| #[trigger] met(all, upto + 1, key) == (met(all, upto, key) || key == *all[upto].0),
{
    assert forall|key: K| #[trigger] met(all, upto + 1, key) == (met(all, upto, key) || key == *all[upto].0) by {
        if met(all, upto, key) {
            let i = choose|i: int| 0 <= i < upto && *(#[trigger] all[i]).0 == key;
            assert(0 <= i < upto + 1 && *all[i].0 == key);
        }
        if met(all, upto + 1, key) {
            let i = choose|i: int| 0 <= i < upto + 1 && *(#[trigger] all[i]).0 == key;
            if i < upto { assert(met(all, upto, key)); }
        }
    }
}

}

/// Whether the coming time is before the one held. Of two deadlines the earlier stays.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (coming.0 < held.0)))]
pub(super) fn sooner(coming: Timestamp, held: Timestamp) -> bool { coming.0 < held.0 }

/// Whether the coming time is after the one held.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (coming.0 > held.0)))]
pub(super) fn later(coming: Timestamp, held: Timestamp) -> bool { coming.0 > held.0 }

/// Whether the coming position is past the one held.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (coming > held)))]
pub(super) fn further(coming: u64, held: u64) -> bool { coming > held }

/// Whether the coming version is before the one held.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (coming.0 < held.0)))]
pub(super) fn earlier(coming: Version, held: Version) -> bool { coming.0 < held.0 }

/// Whether the coming mark takes a version that the one held does not.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !held.reaches(coming.time, coming.version, coming.ordinal)))]
pub(super) fn wider(coming: EraseMark, held: EraseMark) -> bool { !held.covers(coming.time, coming.version, coming.ordinal) }

/// Whether the coming erase, at a time and a version, is before the one held.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (coming.0.0 < held.0.0 || (coming.0.0 == held.0.0 && coming.1 < held.1)),
))]
pub(super) fn admitted_before(coming: (Timestamp, u64), held: (Timestamp, u64)) -> bool {
    if coming.0.0 == held.0.0 { coming.1 < held.1 } else { coming.0.0 < held.0.0 }
}

/// Notes `value` under `key`. A value that is there stays unless `wins` says that the new one takes its place.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires forall|a: V, b: V| #[trigger] call_requires(wins, (a, b)),
    ensures sound(old(held)) ==> {
        &&& sound(final(held))
        &&& picked(wins, at(old(held)@, key), Some(value), at(final(held)@, key))
        &&& forall|other: K| other != key ==> #[trigger] at(final(held)@, other) == at(old(held)@, other)
    },
))]
pub(super) fn note<K: Ord, V: Copy, F: Fn(V, V) -> bool>(held: &mut BTreeMap<K, V>, key: K, value: V, wins: F) {
    let stays = match held.get(&key) {
        Some(ours) => !wins(value, *ours),
        None => false,
    };
    if !stays { held.insert(key, value); }
}

/// Joins `other` into `held`. No key of either is lost, and under a key of both the value stays that `wins` prefers.
#[cfg_attr(verus_keep_ghost, verifier::exec_allows_no_decreases_clause)]
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires forall|a: V, b: V| #[trigger] call_requires(wins, (a, b)),
    ensures sound(old(held)) && sound(other) ==> sound(final(held)) && joined(final(held)@, old(held)@, other@, wins),
))]
pub(super) fn join<K: Ord + Copy, V: Copy, F: Fn(V, V) -> bool>(held: &mut BTreeMap<K, V>, other: &BTreeMap<K, V>, wins: F) {
    let entries = other.iter();
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = entries.remaining();
        let ghost before = held@;
        let ghost kept = sound(&*held) && sound(other);
    }
    #[cfg(verus_keep_ghost)]
    proof! { if kept { pairs_walk(all, other@); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq() == all,
            forall|a: V, b: V| #[trigger] call_requires(wins, (a, b)),
            kept ==> {
                &&& sound(&*held)
                &&& walks(all, other@)
                &&& forall|key: K| #![trigger at(held@, key)]
                    half_joined(held@, before, other@, all, iter.index@ as int, wins, key)
            },
    ))]
    for (key, theirs) in entries {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost was = held@; }
        #[cfg(verus_keep_ghost)]
        proof! {
            if kept {
                one_more_is_met(all, iter.index@ as int);
                assert(*all[iter.index@ as int].0 == *key);
                assert(at(other@, *key) == Some(*theirs));
            }
        }
        let stays = match held.get(key) {
            Some(ours) => !wins(*theirs, *ours),
            None => false,
        };
        if !stays { held.insert(*key, *theirs); }
        #[cfg(verus_keep_ghost)]
        proof! {
            if kept {
                assert forall|k: K| #![trigger at(held@, k)]
                    half_joined(held@, before, other@, all, iter.index@ as int + 1, wins, k) by {
                    let previous = at(was, k);
                    if k != *key { assert(at(held@, k) == previous); }
                }
            }
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        if kept {
            assert forall|key: K| #![trigger at(held@, key)] picked(wins, at(before, key), at(other@, key), at(held@, key)) by {
                assert(half_joined(held@, before, other@, all, all.len() as int, wins, key));
                if other@.contains_key(key) {
                    assert(met(all, all.len() as int, key));
                } else if met(all, all.len() as int, key) {
                    let i = choose|i: int| 0 <= i < all.len() && *(#[trigger] all[i]).0 == key;
                    assert(other@.contains_key(*all[i].0));
                }
            }
        }
    }
}

/// Whether `asked` has a key that `held` lacks.
#[cfg_attr(verus_keep_ghost, verifier::exec_allows_no_decreases_clause)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    sound(held) && sound(asked) ==> out == (exists|key: K| #[trigger] asked@.contains_key(key) && !held@.contains_key(key)),
))]
pub(super) fn lacks<K: Ord, V, W>(held: &BTreeMap<K, W>, asked: &BTreeMap<K, V>) -> bool {
    let entries = asked.iter();
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = entries.remaining();
        let ghost kept = sound(held) && sound(asked);
    }
    #[cfg(verus_keep_ghost)]
    proof! { if kept { pairs_walk(all, asked@); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq() == all,
            kept == (sound(held) && sound(asked)),
            kept ==> walks(all, asked@),
            kept ==> forall|k: int| 0 <= k < iter.index@ ==> held@.contains_key(*(#[trigger] all[k]).0),
    ))]
    for (key, _value) in entries {
        let known = match held.get(key) { Some(_) => true, None => false };
        if !known {
            #[cfg(verus_keep_ghost)]
            proof! {
                if kept {
                    assert(*all[iter.index@ as int].0 == *key);
                    assert(asked@.contains_key(*key) && !held@.contains_key(*key));
                }
            }
            return true;
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        if kept {
            assert forall|key: K| #[trigger] asked@.contains_key(key) implies held@.contains_key(key) by {
                let k = choose|k: int| 0 <= k < all.len() && *(#[trigger] all[k]).0 == key;
                assert(held@.contains_key(*all[k].0));
            }
        }
    }
    false
}

/// Every entry of `asked` whose key `held` lacks, ascending, and no other entry.
#[cfg_attr(verus_keep_ghost, verifier::exec_allows_no_decreases_clause)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    sound(held) && sound(asked) ==> {
        &&& forall|key: K| #[trigger] asked@.contains_key(key) && !held@.contains_key(key) ==> among(out@, key, asked@[key])
        &&& forall|i: int| 0 <= i < out@.len() ==> {
            &&& asked@.contains_key(*(#[trigger] out@[i]).0) && !held@.contains_key(*out@[i].0)
            &&& asked@[*out@[i].0] == *out@[i].1
        }
    },
))]
pub(super) fn all_lacking<'a, K: Ord, V, W>(held: &BTreeMap<K, W>, asked: &'a BTreeMap<K, V>) -> Vec<(&'a K, &'a V)> {
    let entries = asked.iter();
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = entries.remaining();
        let ghost kept = sound(held) && sound(asked);
    }
    #[cfg(verus_keep_ghost)]
    proof! { if kept { pairs_walk(all, asked@); } }
    let mut lacking: Vec<(&'a K, &'a V)> = Vec::new();
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq() == all,
            kept ==> {
                &&& sound(held) && sound(asked) && walks(all, asked@)
                &&& forall|k: int| 0 <= k < iter.index@ && !held@.contains_key(*(#[trigger] all[k]).0)
                    ==> among(lacking@, *all[k].0, *all[k].1)
                &&& forall|i: int| 0 <= i < lacking@.len() ==> {
                    &&& asked@.contains_key(*(#[trigger] lacking@[i]).0) && !held@.contains_key(*lacking@[i].0)
                    &&& asked@[*lacking@[i].0] == *lacking@[i].1
                }
            },
    ))]
    for (key, value) in entries {
        let known = match held.get(key) { Some(_) => true, None => false };
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost was = lacking@; }
        if !known { lacking.push((key, value)); }
        #[cfg(verus_keep_ghost)]
        proof! {
            if kept {
                let next = iter.index@ as int;
                assert(*all[next].0 == *key && *all[next].1 == *value);
                if !known { assert(lacking@[was.len() as int] == (key, value)); }
                assert forall|k: int| 0 <= k < next + 1 && !held@.contains_key(*(#[trigger] all[k]).0)
                    implies among(lacking@, *all[k].0, *all[k].1) by {
                    if k < next {
                        let i = choose|i: int| 0 <= i < was.len() && *(#[trigger] was[i]).0 == *all[k].0 && *was[i].1 == *all[k].1;
                        assert(lacking@[i] == was[i]);
                    }
                }
            }
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        if kept {
            assert forall|key: K| #[trigger] asked@.contains_key(key) && !held@.contains_key(key)
                implies among(lacking@, key, asked@[key]) by {
                let k = choose|k: int| 0 <= k < all.len() && *(#[trigger] all[k]).0 == key;
                assert(asked@.contains_key(*all[k].0));
            }
        }
    }
    lacking
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_join_keeps_every_key_and_the_value_that_wins() {
        let (mine, theirs) = (BTreeMap::from([(1, 10), (2, 20)]), BTreeMap::from([(2, 21), (3, 30)]));
        let both = |wins: fn(u64, u64) -> bool| { let mut held = mine.clone(); join(&mut held, &theirs, wins); held };
        assert_eq!(both(further), BTreeMap::from([(1, 10), (2, 21), (3, 30)]));
        assert_eq!(both(|coming, held| coming < held), BTreeMap::from([(1, 10), (2, 20), (3, 30)]));
        assert!(lacks(&mine, &theirs) && !lacks(&both(further), &theirs));
    }

    #[test]
    fn each_lacking_entry_is_listed_in_order() {
        let asked: BTreeMap<_, _> = [(1, 'a'), (2, 'b'), (3, 'c')].into();
        let held: BTreeMap<_, _> = [(2, ()), (4, ())].into();
        assert_eq!(all_lacking(&held, &asked), [(&1, &'a'), (&3, &'c')]);
        assert!(all_lacking(&asked, &asked).is_empty());
    }
}
