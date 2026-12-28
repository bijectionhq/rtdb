//! The bags of a maintained view: how many copies of each value it holds.
//!
//! Values that compare equal are one value, whatever else tells them apart, and the first one that came is the one that is
//! kept. A bag has no entry without a copy, so it is empty exactly where it holds nothing. The bag of a stored relation holds no
//! count below zero. The bag of a change may, since a row can leave before it comes within one commit. The Verus area is
//! `counted_bag`.

#![allow(unexpected_cfgs)]

use rtdb_typed_model::maintained::{counts::counted, Refusal};
use std::collections::BTreeMap;

use rtdb_scalar::lookup;
#[cfg(verus_keep_ghost)]
use rtdb_scalar::{comparison::{comparison, same}, lookup::stands};
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::btree::*};

/// What a change did to the entries of a bag.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum MapMutation {
    Unchanged,
    Inserted,
    Removed,
}

#[cfg(verus_keep_ghost)]
verus! {
/// The copies of `value`.
pub open spec fn copies<T: Ord>(bag: Map<T, i64>, value: T) -> int {
    if exists|key: T| #[trigger] bag.contains_key(key) && same(value, key) {
        bag[choose|key: T| #[trigger] bag.contains_key(key) && same(value, key)] as int
    } else {
        0
    }
}

/// No entry stands for nothing.
pub open spec fn none_empty<T>(bag: Map<T, i64>) -> bool { forall|key: T| #[trigger] bag.contains_key(key) ==> bag[key] != 0 }

/// Each entry stands for rows that are there.
pub open spec fn all_held<T>(bag: Map<T, i64>) -> bool { forall|key: T| #[trigger] bag.contains_key(key) ==> bag[key] > 0 }

pub(super) proof fn an_entry_has_the_copies<T: Ord>(bag: &BTreeMap<T, i64>, value: T, key: T)
    requires stands(bag), bag@.contains_key(key), same(value, key),
    ensures copies(bag@, value) == bag@[key],
{
    comparison::<T>();
    let found = choose|key: T| #[trigger] bag@.contains_key(key) && same(value, key);
    assert(bag@.contains_key(found) && same(value, found));
    assert(same(found, value));
    assert(same(found, key));
}

/// Values that compare equal have the same copies.
pub(super) proof fn one_value_has_one_count<T: Ord>(bag: &BTreeMap<T, i64>, one: T, other: T)
    requires stands(bag), same(one, other),
    ensures copies(bag@, one) == copies(bag@, other),
{
    comparison::<T>();
    assert(same(other, one));
    if exists|key: T| #[trigger] bag@.contains_key(key) && same(one, key) {
        let key = choose|key: T| #[trigger] bag@.contains_key(key) && same(one, key);
        assert(same(other, key));
        an_entry_has_the_copies(bag, one, key);
        an_entry_has_the_copies(bag, other, key);
    } else if exists|key: T| #[trigger] bag@.contains_key(key) && same(other, key) {
        let key = choose|key: T| #[trigger] bag@.contains_key(key) && same(other, key);
        assert(same(one, key));
    }
}

/// One entry is set to `count`, and every other value keeps its copies.
proof fn one_entry_moves<T: Ord>(before: &BTreeMap<T, i64>, after: &BTreeMap<T, i64>, value: T, key: T, count: i64)
    requires
        stands(before),
        stands(after),
        same(value, key),
        forall|other: T| #[trigger] before@.contains_key(other) && same(value, other) ==> other == key,
        after@ == if count == 0 { before@.remove(key) } else { before@.insert(key, count) },
    ensures
        forall|other: T| #[trigger] copies(after@, other)
            == if same(value, other) { count as int } else { copies(before@, other) },
{
    comparison::<T>();
    assert forall|other: T| #[trigger] copies(after@, other)
        == if same(value, other) { count as int } else { copies(before@, other) } by {
        if same(value, other) {
            assert(same(other, value));
            assert(same(other, key));
            if count != 0 {
                assert(after@.contains_key(key));
                an_entry_has_the_copies(after, other, key);
            } else if exists|found: T| #[trigger] after@.contains_key(found) && same(other, found) {
                let found = choose|found: T| #[trigger] after@.contains_key(found) && same(other, found);
                assert(same(value, found));
                assert(before@.contains_key(found));
                assert(false);
            }
        } else {
            if same(other, key) {
                assert(same(key, value));
                assert(same(other, value));
                assert(false);
            }
            if exists|found: T| #[trigger] before@.contains_key(found) && same(other, found) {
                let found = choose|found: T| #[trigger] before@.contains_key(found) && same(other, found);
                assert(found != key);
                assert(after@.contains_key(found));
                an_entry_has_the_copies(before, other, found);
                an_entry_has_the_copies(after, other, found);
            } else if exists|found: T| #[trigger] after@.contains_key(found) && same(other, found) {
                let found = choose|found: T| #[trigger] after@.contains_key(found) && same(other, found);
                assert(found != key);
                assert(before@.contains_key(found));
                assert(false);
            }
        }
    }
}

pub(super) proof fn nothing_is_held_below_zero<T: Ord>(bag: &BTreeMap<T, i64>, value: T)
    requires stands(bag), all_held(bag@),
    ensures copies(bag@, value) >= 0,
{
    if exists|key: T| #[trigger] bag@.contains_key(key) && same(value, key) {
        let key = choose|key: T| #[trigger] bag@.contains_key(key) && same(value, key);
        an_entry_has_the_copies(bag, value, key);
    }
}

proof fn a_count_fits<T: Ord>(bag: &BTreeMap<T, i64>, value: T)
    ensures i64::MIN <= copies(bag@, value) <= i64::MAX,
{
}

/// An entry that is set to its old count and a change has the change.
proof fn the_change_is_added<T: Ord>(
    before: &BTreeMap<T, i64>, after: &BTreeMap<T, i64>, value: T, had: i64, delta: i64, next: i64,
)
    requires
        stands(before),
        had == copies(before@, value),
        next == had + delta,
        forall|other: T| #[trigger] copies(after@, other)
            == if same(value, other) { next as int } else { copies(before@, other) },
    ensures
        forall|other: T| #[trigger] copies(after@, other)
            == copies(before@, other) + if same(value, other) { delta as int } else { 0 },
{
    assert forall|other: T| #[trigger] copies(after@, other)
        == copies(before@, other) + if same(value, other) { delta as int } else { 0 } by {
        if same(value, other) { one_value_has_one_count(before, value, other); }
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures stands(bag) ==> out == copies(bag@, *value)))]
fn held<T: Ord>(bag: &BTreeMap<T, i64>, value: &T) -> i64 {
    let found = lookup::at(bag, value);
    #[cfg(verus_keep_ghost)]
    proof! {
        if stands(bag) {
            if let Some(count) = found {
                let key = choose|key: T| #[trigger] bag@.contains_key(key) && same(*value, key) && bag@[key] == *count;
                an_entry_has_the_copies(bag, *value, key);
            }
        }
    }
    match found {
        Some(count) => *count,
        None => 0,
    }
}

/// Sets the copies of one value. A value without a copy has no entry.
#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures
        stands(old(bag)) ==> stands(final(bag)),
        stands(old(bag)) ==> forall|other: T| #[trigger] copies(final(bag)@, other)
            == if same(value, other) { count as int } else { copies(old(bag)@, other) },
        stands(old(bag)) && none_empty(old(bag)@) ==> none_empty(final(bag)@),
        stands(old(bag)) && all_held(old(bag)@) && count >= 0 ==> all_held(final(bag)@),
))]
fn settle<T: Ord>(bag: &mut BTreeMap<T, i64>, value: T, count: i64) {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost start = *bag; }
    #[cfg(verus_keep_ghost)]
    proof! {
        broadcast use vstd::laws_cmp::lemma_ref_obeys_cmp_spec;
        if stands(&start) {
            assert(vstd::laws_cmp::obeys_cmp::<&T>());
            comparison::<T>();
        }
    }
    let had = if count == 0 { bag.remove(&value) } else { bag.insert(value, count) };
    #[cfg(verus_keep_ghost)]
    proof! {
        if stands(&start) {
            if had is Some {
                let key = choose|key: T| #[trigger] start@.contains_key(key) && same(value, key)
                    && bag@ == if count == 0 { start@.remove(key) } else { start@.insert(key, count) };
                assert forall|other: T| #[trigger] start@.contains_key(other) && same(value, other) implies other == key by {
                    assert(same(other, value));
                    assert(same(other, key));
                }
                one_entry_moves(&start, &*bag, value, key, count);
            } else {
                if start@.contains_key(value) { assert(same(value, value)); }
                if count == 0 { assert(start@.remove(value) =~= start@); }
                one_entry_moves(&start, &*bag, value, value, count);
            }
        }
    }
    let _ = had;
}

/// What the entry of a value does where its copies go from `had` to `next`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Inserted == (had == 0 && next != 0), out is Removed == (had != 0 && next == 0),
))]
fn moved(had: i64, next: i64) -> MapMutation {
    if had == 0 {
        if next == 0 { MapMutation::Unchanged } else { MapMutation::Inserted }
    } else if next == 0 {
        MapMutation::Removed
    } else {
        MapMutation::Unchanged
    }
}

/// What [`adjust`] would answer. The bag stays as it is.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        stands(bag) && all_held(bag@) ==> {
            let had = copies(bag@, *value);
            &&& out is Ok == (0 <= had + delta <= i64::MAX)
            &&& out == Ok::<MapMutation, Refusal>(MapMutation::Inserted) <==> had == 0 && 0 < delta
            &&& out == Ok::<MapMutation, Refusal>(MapMutation::Removed) <==> had > 0 && had + delta == 0
        },
))]
pub(super) fn foreseen<T: Ord>(bag: &BTreeMap<T, i64>, value: &T, delta: i64) -> Result<MapMutation, Refusal> {
    let had = held(bag, value);
    #[cfg(verus_keep_ghost)]
    proof! { if stands(bag) && all_held(bag@) { nothing_is_held_below_zero(bag, *value); } }
    let next = counted(had, delta)?;
    Ok(moved(had, next))
}

/// Takes copies into the bag of a stored relation. A row leaves no more often than it came, and a refused change leaves the bag
/// as it is.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Err ==> *final(bag) == *old(bag),
        stands(old(bag)) && all_held(old(bag)@) ==> {
            let had = copies(old(bag)@, value);
            &&& stands(final(bag)) && all_held(final(bag)@)
            &&& out is Ok == (0 <= had + delta <= i64::MAX)
            &&& out is Ok ==> forall|other: T| #[trigger] copies(final(bag)@, other)
                == copies(old(bag)@, other) + if same(value, other) { delta as int } else { 0 }
            &&& out == Ok::<MapMutation, Refusal>(MapMutation::Inserted) <==> had == 0 && 0 < delta
            &&& out == Ok::<MapMutation, Refusal>(MapMutation::Removed) <==> had > 0 && had + delta == 0
        },
))]
pub(super) fn adjust<T: Ord>(bag: &mut BTreeMap<T, i64>, value: T, delta: i64) -> Result<MapMutation, Refusal> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost start = *bag; }
    let had = held(bag, &value);
    #[cfg(verus_keep_ghost)]
    proof! { if stands(&start) && all_held(start@) { nothing_is_held_below_zero(&start, value); } }
    let next = counted(had, delta)?;
    settle(bag, value, next);
    #[cfg(verus_keep_ghost)]
    proof! { if stands(&start) { the_change_is_added(&start, &*bag, value, had, delta, next); } }
    Ok(moved(had, next))
}

/// Takes copies into the bag of a change, where a row may leave before it comes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Err ==> *final(bag) == *old(bag),
        stands(old(bag)) && none_empty(old(bag)@) ==> {
            let had = copies(old(bag)@, value);
            &&& stands(final(bag)) && none_empty(final(bag)@)
            &&& out is Ok == (i64::MIN <= had + delta <= i64::MAX)
            &&& out is Ok ==> forall|other: T| #[trigger] copies(final(bag)@, other)
                == copies(old(bag)@, other) + if same(value, other) { delta as int } else { 0 }
        },
))]
pub(super) fn consolidate_entry<T: Ord>(bag: &mut BTreeMap<T, i64>, value: T, delta: i64) -> Result<(), Refusal> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost start = *bag; }
    if delta == 0 {
        #[cfg(verus_keep_ghost)]
        proof! { a_count_fits(&start, value); }
        return Ok(());
    }
    let had = held(bag, &value);
    let next = match had.checked_add(delta) {
        Some(next) => next,
        None => return Err(Refusal::Overflow),
    };
    settle(bag, value, next);
    #[cfg(verus_keep_ghost)]
    proof! { if stands(&start) { the_change_is_added(&start, &*bag, value, had, delta, next); } }
    Ok(())
}
