//! The rows of one side of a live join: a bag for each key.
//!
//! A key has an entry exactly while a row is held under it, so whether a row of the other side has a partner is whether its key
//! has an entry. The Verus area is `keyed_bags`.

#![allow(unexpected_cfgs)]

use rtdb_typed_model::maintained::Refusal;
use std::collections::BTreeMap;

#[cfg(verus_keep_ghost)]
use rtdb_scalar::{comparison::{comparison, same}, lookup::stands};
#[cfg(verus_keep_ghost)]
use vstd::{laws_cmp::obeys_cmp, prelude::*, std_specs::btree::*};

#[cfg(verus_keep_ghost)]
use super::bags::{all_held, copies, nothing_is_held_below_zero};
use super::bags::{adjust, MapMutation};

pub(super) type KeyedBags<K, R> = BTreeMap<K, BTreeMap<R, i64>>;

/// What a change left of the key and of the row.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Taken {
    /// Whether a row was held under the key, and whether one is now.
    pub(super) key: (bool, bool),
    /// Whether the row itself was held, and whether it is now.
    pub(super) row: (bool, bool),
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn has<K: Ord, R>(held: Map<K, BTreeMap<R, i64>>, key: K) -> bool {
    exists|stored: K| #[trigger] held.contains_key(stored) && same(key, stored)
}

/// The rows under `key`.
pub open spec fn bag_of<K: Ord, R>(held: Map<K, BTreeMap<R, i64>>, key: K) -> Map<R, i64> {
    if has(held, key) {
        held[choose|stored: K| #[trigger] held.contains_key(stored) && same(key, stored)]@
    } else {
        Map::empty()
    }
}

pub open spec fn copies_at<K: Ord, R: Ord>(held: Map<K, BTreeMap<R, i64>>, key: K, row: R) -> int { copies(bag_of(held, key), row) }

pub open spec fn whole<R: Ord>(bag: BTreeMap<R, i64>) -> bool { stands(&bag) && all_held(bag@) && !bag@.is_empty() }

/// Both orders are lawful, and every entry holds a row.
pub open spec fn sound<K: Ord, R: Ord>(held: &BTreeMap<K, BTreeMap<R, i64>>) -> bool {
    &&& stands(held) && obeys_cmp::<R>()
    &&& forall|key: K| #[trigger] held@.contains_key(key) ==> whole(held@[key])
}

pub(super) proof fn the_bag_is<K: Ord, R: Ord>(held: &BTreeMap<K, BTreeMap<R, i64>>, key: K, stored: K)
    requires stands(held), held@.contains_key(stored), same(key, stored),
    ensures has(held@, key), bag_of(held@, key) == held@[stored]@,
{
    comparison::<K>();
    let found = choose|found: K| #[trigger] held@.contains_key(found) && same(key, found);
    assert(held@.contains_key(found) && same(key, found));
    assert(same(found, key));
    assert(same(found, stored));
}

/// Only the entry of `key` differs between the two, and `now` says what stands there afterwards.
proof fn one_bag_moves<K: Ord, R: Ord>(
    before: &BTreeMap<K, BTreeMap<R, i64>>, between: &BTreeMap<K, BTreeMap<R, i64>>, after: &BTreeMap<K, BTreeMap<R, i64>>,
    key: K, had: Option<BTreeMap<R, i64>>, now: BTreeMap<R, i64>,
)
    requires
        stands(before), stands(between), stands(after),
        !(has(between@, key)),
        match had {
            Some(bag) => exists|stored: K| #[trigger] before@.contains_key(stored) && same(key, stored) && before@[stored] == bag
                && between@ == before@.remove(stored),
            None => between@ == before@,
        },
        after@ == if now@.is_empty() { between@ } else { between@.insert(key, now) },
    ensures
        has(before@, key) == (had is Some),
        bag_of(before@, key) == (match had { Some(bag) => bag@, None => Map::empty() }),
        has(after@, key) == !now@.is_empty(),
        forall|other: K| #[trigger] bag_of(after@, other) == if same(key, other) { now@ } else { bag_of(before@, other) },
        forall|other: K| same(key, other) ==> #[trigger] bag_of(before@, other) == bag_of(before@, key),
{
    comparison::<K>();
    assert(same(key, key));
    if had is Some {
        let stored = choose|stored: K| #[trigger] before@.contains_key(stored) && same(key, stored) && before@[stored] == had->Some_0
            && between@ == before@.remove(stored);
        the_bag_is(before, key, stored);
    }
    if !now@.is_empty() { assert(after@.contains_key(key)); the_bag_is(after, key, key); }
    assert forall|other: K| same(key, other) implies #[trigger] bag_of(before@, other) == bag_of(before@, key) by {
        assert(same(other, key));
        if has(before@, key) {
            let stored = choose|stored: K| #[trigger] before@.contains_key(stored) && same(key, stored);
            assert(same(other, stored));
            the_bag_is(before, key, stored);
            the_bag_is(before, other, stored);
        } else if has(before@, other) {
            let stored = choose|stored: K| #[trigger] before@.contains_key(stored) && same(other, stored);
            assert(same(key, stored));
        }
    }
    assert forall|other: K| #[trigger] bag_of(after@, other) == if same(key, other) { now@ } else { bag_of(before@, other) } by {
        if same(key, other) {
            assert(same(other, key));
            if !now@.is_empty() {
                the_bag_is(after, other, key);
            } else {
                if has(after@, other) {
                    let stored = choose|stored: K| #[trigger] after@.contains_key(stored) && same(other, stored);
                    assert(same(key, stored));
                    assert(between@.contains_key(stored));
                }
                assert(now@ =~= Map::empty());
            }
        } else if has(before@, other) {
            let stored = choose|stored: K| #[trigger] before@.contains_key(stored) && same(other, stored);
            assert(same(stored, other));
            assert(!same(key, stored));
            assert(between@.contains_key(stored));
            assert(after@.contains_key(stored) && after@[stored] == before@[stored]);
            the_bag_is(before, other, stored);
            the_bag_is(after, other, stored);
        } else if has(after@, other) {
            let stored = choose|stored: K| #[trigger] after@.contains_key(stored) && same(other, stored);
            if stored == key { assert(same(key, other)); }
            assert(before@.contains_key(stored));
        }
    }
}
}

/// Takes `delta` copies of `row` under `key`. A row leaves no more often than it came, and a refused change moves no copy.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        sound(old(held)) ==> {
            let had = copies_at(old(held)@, key, row);
            &&& sound(final(held))
            &&& out is Ok == (0 <= had + delta <= i64::MAX)
            &&& out is Err ==> forall|other: K| #[trigger] bag_of(final(held)@, other) == bag_of(old(held)@, other)
            &&& out matches Ok(taken) ==> {
                &&& forall|other: K, peer: R| #[trigger] copies_at(final(held)@, other, peer)
                    == copies_at(old(held)@, other, peer) + if same(key, other) && same(row, peer) { delta as int } else { 0 }
                &&& taken.key == (has(old(held)@, key), has(final(held)@, key))
                &&& delta != 0 ==> taken.row == (had > 0, had + delta > 0)
            }
        },
))]
pub(super) fn take<K: Ord, R: Ord>(held: &mut KeyedBags<K, R>, key: K, row: R, delta: i64) -> Result<Taken, Refusal> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost start = *held; let ghost given = key; let ghost wanted = row; }
    #[cfg(verus_keep_ghost)]
    proof! {
        broadcast use vstd::laws_cmp::lemma_ref_obeys_cmp_spec;
        if stands(&start) { assert(obeys_cmp::<&K>()); comparison::<K>(); }
    }
    let stored = held.remove(&key);
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost between = *held; let ghost had = stored; }
    #[cfg(verus_keep_ghost)]
    proof! {
        if sound(&start) {
            if had is Some {
                let place = choose|place: K| #[trigger] start@.contains_key(place) && same(given, place) && start@[place] == had->Some_0
                    && between@ == start@.remove(place);
                assert(start@.contains_key(place) && whole(start@[place]));
                if has(between@, given) {
                    let other = choose|other: K| #[trigger] between@.contains_key(other) && same(given, other);
                    assert(start@.contains_key(other) && other != place);
                    assert(same(other, given));
                    assert(same(other, place));
                }
            }
            assert(!(has(between@, given)));
        }
    }
    let known = stored.is_some();
    let mut rows = match stored {
        Some(rows) => rows,
        None => BTreeMap::new(),
    };
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost bag = rows; }
    let adjusted = adjust(&mut rows, row, delta);
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost now = rows; }
    let keeps = !rows.is_empty();
    if keeps { held.insert(key, rows); }
    #[cfg(verus_keep_ghost)]
    proof! {
        if sound(&start) {
            assert(stands(&bag) && all_held(bag@));
            assert(bag@ == match had { Some(bag) => bag@, None => Map::<R, i64>::empty() });
            one_bag_moves(&start, &between, &*held, given, had, now);
            assert(bag_of(start@, given) == bag@);
            nothing_is_held_below_zero(&bag, wanted);
            assert forall|key: K| #[trigger] held@.contains_key(key) implies whole(held@[key]) by {
                if key != given || now@.is_empty() { assert(start@.contains_key(key)); }
            }
            if adjusted is Err {
                assert(now@ == bag@);
                assert forall|other: K| #[trigger] bag_of(held@, other) == bag_of(start@, other) by {
                    if same(given, other) { assert(bag_of(start@, other) == bag_of(start@, given)); }
                }
            } else {
                assert forall|other: K, peer: R| #[trigger] copies_at(held@, other, peer)
                    == copies_at(start@, other, peer) + if same(given, other) && same(wanted, peer) { delta as int } else { 0 } by {
                    if same(given, other) {
                        assert(bag_of(start@, other) == bag_of(start@, given));
                        assert(copies(now@, peer) == copies(bag@, peer) + if same(wanted, peer) { delta as int } else { 0 });
                    }
                }
            }
        }
    }
    let mutation = adjusted?;
    Ok(Taken {
        key: (known, keeps),
        row: (!matches!(mutation, MapMutation::Inserted), !matches!(mutation, MapMutation::Removed)),
    })
}
