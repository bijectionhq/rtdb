//! Laws of the indexes that stand beside a map.

use crate::{
    id::Iid,
    keyed::{Asked, Ascending, Contained, EmptyGroup, Grouped, Lent, Members, Ordered, Rows, Shown, Stored, between, set_enter, set_leave, set_probe, stored_key, stored_pair},
    keyed_index::{Noted, asked_by, least_times, list_under, listed, no_empty_list, notes, reaches, relist, renote, requested, supplied},
};
use std::collections::{BTreeMap, BTreeSet};
use vstd::{laws_cmp::{obeys_cmp, obeys_cmp_concrete_eq}, pervasive::{cloned, obeys_clone_eq, strictly_cloned}, prelude::*, std_specs::btree::*};

verus! {

/// A false payload may precede the first true entry or be the only payload in the window.
fn first_marked<'a, K: Ordered, M: Ascending<K, bool>>(
    map: &'a M, after: Option<&K>, through: Option<&K>,
) -> (out: Option<(&'a K, &'a bool)>)
    ensures match out {
        Some((key, marked)) => {
            &&& *marked && map.held(*key) == Some(true) && between(after, through, *key)
            &&& forall|other: K| #[trigger] map.held(other) == Some(true) && between(after, through, other)
                ==> !other.below(key)
        },
        None => forall|other: K| #[trigger] map.held(other) == Some(true) ==> !between(after, through, other),
    },
{
    map.first_where(after, through, |_key: &K, marked: &bool| -> (hit: bool)
        ensures hit == *marked
    { *marked })
}

/// A scan and a point lookup must agree even if the predicate skips earlier rows.
fn marked_lookup<K: Ordered, M: Ascending<K, bool>>(
    map: &M, after: Option<&K>, through: Option<&K>,
) -> (out: Option<bool>)
    ensures
        out is Some ==> out == Some(true),
        (out is Some) == (exists|k: K| #[trigger] map.held(k) == Some(true) && between(after, through, k)),
{
    match first_marked(map, after, through) {
        Some((key, _)) => {
            assert(map.held(*key) == Some(true) && between(after, through, *key));
            match map.get(key) { Some(value) => Some(*value), None => None }
        },
        None => None,
    }
}

/// A temporary replacement returns its own payload and restores every prior observation.
fn temporary_entry<K: Copy, V: Copy, M: Rows<K, V>>(
    map: &mut M, key: K, value: V,
) -> (out: (Option<V>, Option<V>))
    ensures
        out == (old(map).held(key), Some(value)),
        forall|k: K| #[trigger] final(map).held(k) == old(map).held(k),
{
    let saved = match map.get(&key) { Some(v) => Some(*v), None => None };
    map.set(key, value);
    let removed = map.take(&key);
    if let Some(prior) = saved { map.set(key, prior); }
    (saved, removed)
}

/// Insertion and removal must agree with the point probe on both sides of the edit.
fn probe_member<T: Copy, S: Asked<T> + Members<T>>(set: &mut S, item: T)
    -> (out: (bool, bool, bool, bool))
    ensures
        out == (old(set).has(item), !old(set).has(item), true, true),
        forall|t: T| #[trigger] final(set).has(t) == (t != item && old(set).has(t)),
{
    let before = set.holds(&item);
    let fresh = set.enter(item);
    let during = set.holds(&item);
    let removed = set.leave(&item);
    (before, fresh, during, removed)
}

/// A duplicate insertion cannot leave a second copy after the sole member is removed.
fn singleton_cycle<T: Copy, S: Grouped<T>>(item: T) -> (out: (bool, bool, bool, bool, bool))
    ensures out == (true, false, false, true, true),
{
    let mut group = S::none();
    let first = group.enter(item);
    let again = group.enter(item);
    assert(group.has(item));
    let empty_after_insert = group.is_none();
    let last = group.leave(&item);
    proof {
        assert forall|t: T| !#[trigger] group.has(t) by {}
    }
    (first, again, empty_after_insert, last, group.is_none())
}

proof fn database_numbers_are_ordered()
    ensures obeys_cmp::<u128>(), obeys_cmp_concrete_eq::<u128>(),
{
    reveal(obeys_cmp);
    reveal(vstd::laws_cmp::obeys_cmp_partial_ord);
    reveal(vstd::laws_cmp::obeys_cmp_ord);
    reveal(obeys_cmp_concrete_eq);
}

/// Adding events can only extend a row's history towards earlier instants.
proof fn adding_events_never_shortens_history(
    rows: Seq<(Iid, i64)>, more: Seq<(Iid, i64)>, first: Map<Iid, i64>, second: Map<Iid, i64>, now: i64,
)
    requires
        forall|i: int| 0 <= i < rows.len() ==> more.contains(#[trigger] rows[i]),
        forall|key: Iid| #[trigger] first.contains_key(key) ==> supplied(rows, key, first[key], now),
        forall|j: int| 0 <= j < more.len() ==> asked_by(second, (#[trigger] more[j]).0, more[j].1, now),
    ensures
        forall|key: Iid| #[trigger] first.contains_key(key) ==> second.contains_key(key) && second[key] <= first[key],
{
    assert forall|key: Iid| #[trigger] first.contains_key(key)
        implies second.contains_key(key) && second[key] <= first[key] by {
        assert(supplied(rows, key, first[key], now));
        let i = choose|i: int| 0 <= i < rows.len() && (#[trigger] rows[i]).0 == key && (first[key] == now || first[key] == rows[i].1);
        assert(more.contains(rows[i]));
        let j = choose|j: int| 0 <= j < more.len() && more[j] == rows[i];
        assert(asked_by(second, more[j].0, more[j].1, now));
    }
}

/// Reordering or repeating events cannot change any history read, even when reusing two different scratch maps.
fn repeated_events_ask_for_the_same_history(
    rows: &[(Iid, i64)], replay: &[(Iid, i64)], now: i64,
    first: &mut BTreeMap<Iid, i64>, second: &mut BTreeMap<Iid, i64>,
)
    requires
        forall|i: int| 0 <= i < rows@.len() ==> replay@.contains(#[trigger] rows@[i]),
        forall|j: int| 0 <= j < replay@.len() ==> rows@.contains(#[trigger] replay@[j]),
    ensures final(first)@ == final(second)@,
{
    least_times(first, rows, now);
    least_times(second, replay, now);
    proof {
        adding_events_never_shortens_history(rows@, replay@, first@, second@, now);
        adding_events_never_shortens_history(replay@, rows@, second@, first@, now);
        assert forall|key: Iid| #[trigger] first@.dom().contains(key) == second@.dom().contains(key) by {
            assert(first@.contains_key(key) == first@.dom().contains(key));
            assert(second@.contains_key(key) == second@.dom().contains(key));
        }
        assert(first@.dom() =~= second@.dom());
        assert forall|key: Iid| first@.contains_key(key) implies #[trigger] first@[key] == second@[key] by {
            assert(second@.contains_key(key));
        }
        assert(first@ =~= second@);
    }
}

/// Moving the commit earlier adds exactly the written rows at and after the new commit.
/// Below it, both requests depend only on the row's own events.
fn history_at_an_earlier_commit(
    rows: &[(Iid, i64)], early: i64, late: i64, key: Iid, through: i64,
    first: &mut BTreeMap<Iid, i64>, second: &mut BTreeMap<Iid, i64>,
)
    requires early <= late,
    ensures requested(final(first)@, key, through) <==>
        (requested(final(second)@, key, through) || (early <= through && final(second)@.contains_key(key))),
{
    least_times(first, rows, early);
    least_times(second, rows, late);
    proof {
        assert(requested(first@, key, through) == reaches(rows@, key, through, early));
        assert(requested(second@, key, through) == reaches(rows@, key, through, late));
        if requested(first@, key, through) {
            let i = choose|i: int| 0 <= i < rows@.len() && (#[trigger] rows@[i]).0 == key
                && (rows@[i].1 <= through || early <= through);
            assert(asked_by(second@, key, rows@[i].1, late));
        }
        if requested(second@, key, through) {
            let i = choose|i: int| 0 <= i < rows@.len() && (#[trigger] rows@[i]).0 == key
                && (rows@[i].1 <= through || late <= through);
            assert(asked_by(first@, key, rows@[i].1, early));
        }
        if early <= through && second@.contains_key(key) {
            assert(supplied(rows@, key, second@[key], late));
            let i = choose|i: int| 0 <= i < rows@.len() && (#[trigger] rows@[i]).0 == key
                && (second@[key] == late || second@[key] == rows@[i].1);
            assert(asked_by(first@, key, rows@[i].1, early));
        }
    }
}

/// The persistent collection exposes membership by stored key.
/// A caller can name every such key, even when only the suffix is borrowed.
spec fn contains_as<S, T: Stored<S>, G: Contained<T>>(group: G, keys: Set<S>) -> bool {
    forall|item: T| #[trigger] group.has(item) == keys.contains(<T as Stored<S>>::stored(item))
}

proof fn persistent_membership<S, T: Stored<S>, G: Contained<T>>(group: G, keys: Set<S>, item: T, name: S)
    requires contains_as::<S, T, G>(group, keys), name == <T as Stored<S>>::stored(item),
    ensures keys.contains(name) == group.has(item),
{
}

/// Both an empty constructor and an emptiness probe use this equivalence.
/// A nonempty stored group has a witness in the caller's names.
proof fn persistent_empty<S, T: Stored<S>, G: Contained<T>>(group: G, keys: Set<S>)
    requires contains_as::<S, T, G>(group, keys),
    ensures
        keys == Set::<S>::empty() ==> forall|item: T| !#[trigger] group.has(item),
        keys != Set::<S>::empty() ==> exists|item: T| group.has(item),
{
    if keys != Set::<S>::empty() {
        if !(exists|name: S| keys.contains(name)) {
            assert(keys =~= Set::<S>::empty());
        }
        let name = choose|name: S| keys.contains(name);
        T::covers(name);
        let item = choose|item: T| <T as Stored<S>>::stored(item) == name;
        persistent_membership(group, keys, item, name);
        assert(group.has(item));
    }
}

/// Given the stored insertion and the displaced element, decode the change in caller names.
fn persistent_enter<S, T: Stored<S>, G: Contained<T>>(
    Ghost(before): Ghost<G>, Ghost(after): Ghost<G>, Ghost(keys): Ghost<Set<S>>,
    Ghost(member): Ghost<T>, Ghost(name): Ghost<S>, replaced: Option<S>,
) -> (fresh: bool)
    requires
        name == <T as Stored<S>>::stored(member),
        contains_as::<S, T, G>(before, keys),
        contains_as::<S, T, G>(after, keys.insert(name)),
        replaced is Some <==> keys.contains(name),
    ensures
        fresh == !before.has(member),
        forall|other: T| #[trigger] after.has(other) == (before.has(other) || other == member),
{
    proof {
        assert forall|other: T| #[trigger] after.has(other) == (before.has(other) || other == member) by {
            <T as Stored<S>>::same_name(member, other);
        }
    }
    crate::keyed::keyed_step::is_new(replaced)
}

/// A successful removal changes exactly the caller's membership, even through a borrowed name.
fn persistent_leave<S, T: Stored<S>, G: Contained<T>>(
    Ghost(before): Ghost<G>, Ghost(after): Ghost<G>, Ghost(keys): Ghost<Set<S>>,
    Ghost(member): Ghost<T>, Ghost(name): Ghost<S>, removed: Option<S>,
) -> (changed: bool)
    requires
        name == <T as Stored<S>>::stored(member),
        contains_as::<S, T, G>(before, keys),
        contains_as::<S, T, G>(after, keys.remove(name)),
        removed is Some <==> keys.contains(name),
    ensures
        changed == before.has(member),
        forall|other: T| #[trigger] after.has(other) == (before.has(other) && other != member),
{
    proof {
        assert forall|other: T| #[trigger] after.has(other) == (before.has(other) && other != member) by {
            <T as Stored<S>>::same_name(member, other);
        }
    }
    crate::keyed::keyed_step::was_present(removed)
}

/// All three representations of a key agree about an empty standard group.
fn standard_group_starts_empty() -> (out: bool)
    ensures out,
{
    let owned = <BTreeSet<u64> as EmptyGroup<u64>>::none();
    let borrowed = <BTreeSet<u64> as EmptyGroup<&u64>>::none();
    let paired = <BTreeSet<(u64, u64)> as EmptyGroup<(u64, &u64)>>::none();
    EmptyGroup::<u64>::is_none(&owned)
        && EmptyGroup::<&u64>::is_none(&borrowed)
        && EmptyGroup::<(u64, &u64)>::is_none(&paired)
}

/// The membership frame in the caller's names is exactly the point edit in the stored keys.
/// Both directions matter when the caller borrows only part of a key.
pub proof fn standard_membership_frame<S: Ord, T: Stored<S>>(
    before: BTreeSet<S>, after: BTreeSet<S>, item: T, present: bool,
)
    ensures
        (forall|other: T| #[trigger] after.has(other) == if other == item { present } else { before.has(other) })
            <==> after@ == if present { before@.insert(<T as Stored<S>>::stored(item)) } else { before@.remove(<T as Stored<S>>::stored(item)) },
{
    let name = <T as Stored<S>>::stored(item);
    let edited = if present { before@.insert(name) } else { before@.remove(name) };
    if forall|other: T| #[trigger] after.has(other) == if other == item { present } else { before.has(other) } {
        assert forall|key: S| #[trigger] after@.contains(key) == edited.contains(key) by {
            T::covers(key);
            let other = choose|other: T| <T as Stored<S>>::stored(other) == key;
            <T as Stored<S>>::same_name(item, other);
            assert(after.has(other) == if other == item { present } else { before.has(other) });
        }
        assert(after@ =~= edited);
    }
    if after@ == edited {
        assert forall|other: T| #[trigger] after.has(other) == if other == item { present } else { before.has(other) } by {
            <T as Stored<S>>::same_name(item, other);
        }
    }
}

/// The library's result for a stored key answers the caller's membership question.
pub proof fn standard_holds<S: Ord, T: Stored<S>>(set: BTreeSet<S>, item: T, found: bool)
    requires
        obeys_cmp::<S>(), obeys_cmp_concrete_eq::<S>(), btree_set_inv(&set),
        btree_set_contains_ensures(&set, &<T as Stored<S>>::stored(item), found),
    ensures found == set.has(item),
{
    lemma_btree_set_contains_ensures_if_obeys_cmp_concrete_eq(&set, &<T as Stored<S>>::stored(item), found);
}

/// Inserting the stored key answers whether the name was new and leaves a valid set for the next edit.
pub proof fn standard_enter<S: Ord, T: Stored<S>>(before: BTreeSet<S>, after: BTreeSet<S>, item: T, fresh: bool)
    requires
        obeys_cmp::<S>(), obeys_cmp_concrete_eq::<S>(), btree_set_inv(&before),
        btree_set_insert_ensures(&before, &after, <T as Stored<S>>::stored(item), fresh),
    ensures
        btree_set_inv(&after),
        fresh == !before.has(item),
        forall|other: T| #[trigger] after.has(other) == (before.has(other) || other == item),
{
    lemma_btree_set_insert_ensures_if_obeys_cmp_concrete_eq(&before, &after, <T as Stored<S>>::stored(item), fresh);
    standard_membership_frame(before, after, item, true);
}

/// Removal preserves the other names even when the requested key was already missing.
pub proof fn standard_leave<S: Ord, T: Stored<S>>(before: BTreeSet<S>, after: BTreeSet<S>, item: T, removed: bool)
    requires
        obeys_cmp::<S>(), obeys_cmp_concrete_eq::<S>(), btree_set_inv(&before),
        btree_set_remove_ensures(&before, &after, &<T as Stored<S>>::stored(item), removed),
    ensures
        btree_set_inv(&after),
        removed == before.has(item),
        forall|other: T| #[trigger] after.has(other) == (before.has(other) && other != item),
{
    broadcast use vstd::laws_cmp::lemma_ref_obeys_cmp_spec;
    assert(obeys_cmp::<&S>());
    lemma_btree_set_remove_ensures_if_obeys_cmp_concrete_eq(&before, &after, &<T as Stored<S>>::stored(item), removed);
    standard_membership_frame(before, after, item, false);
}

/// A borrowed probe sees the same entry an owned key replaces.
/// Taking the entry back succeeds even for a duplicate and leaves every other caller's name alone.
fn standard_enter_then_leave<S: Ord, T: Stored<S>>(
    set: &mut BTreeSet<S>, key: S, probe: &S, Ghost(item): Ghost<T>,
) -> (answers: (bool, bool, bool))
    requires
        obeys_cmp::<S>(), obeys_cmp_concrete_eq::<S>(), btree_set_inv(old(set)),
        key == <T as Stored<S>>::stored(item), *probe == key,
    ensures
        btree_set_inv(final(set)),
        answers.0 == old(set).has(item),
        answers.1 == !answers.0,
        answers.2,
        forall|other: T| #[trigger] final(set).has(other) == (old(set).has(other) && other != item),
{
    let ghost before = *set;
    let found = set_probe(set, probe);
    proof { standard_holds(before, item, found); }
    let fresh = set_enter(set, key);
    proof { standard_enter(before, *set, item, fresh); }
    let ghost entered = *set;
    let removed = set_leave(set, probe);
    proof {
        standard_leave(entered, *set, item, removed);
        assert(entered.has(item));
        assert forall|other: T| #[trigger] set.has(other) == (old(set).has(other) && other != item) by {
            assert(entered.has(other) == (old(set).has(other) || other == item));
        }
    }
    (found, fresh, removed)
}

/// The answer comes from the last edit of this key, or from the initial set at position -1.
spec fn source_of_answer<S>(
    edits: Seq<(S, bool)>, end: int, key: S, initial: bool, answer: bool, at: int,
) -> bool {
    &&& -1 <= at < end
    &&& if at == -1 { answer == initial } else { edits[at] == (key, answer) }
    &&& forall|j: int| at < j < end ==> (#[trigger] edits[j]).0 != key
}

spec fn follows_edits<S: Ord>(initial: BTreeSet<S>, set: BTreeSet<S>, edits: Seq<(S, bool)>, end: int, key: S) -> bool {
    exists|at: int| #[trigger] source_of_answer(edits, end, key, initial.has(key), set.has(key), at)
}

/// Each edit reports a change exactly when the probe disagreed with the requested state.
/// After any number of edits an unrelated key still has its original answer.
fn standard_edit_history<S: Ord + Copy>(set: &mut BTreeSet<S>, edits: &[(S, bool)])
    requires obeys_cmp::<S>(), obeys_cmp_concrete_eq::<S>(), btree_set_inv(old(set)),
    ensures
        btree_set_inv(final(set)),
        forall|key: S| #[trigger] follows_edits(*old(set), *final(set), edits@, edits@.len() as int, key),
{
    proof {
        assert forall|key: S| #[trigger] follows_edits(*old(set), *set, edits@, 0, key) by {
            assert(source_of_answer(edits@, 0, key, old(set).has(key), set.has(key), -1));
        }
    }
    let mut end = 0usize;
    while end < edits.len()
        invariant
            end <= edits@.len(), obeys_cmp::<S>(), obeys_cmp_concrete_eq::<S>(), btree_set_inv(set),
            forall|key: S| #[trigger] follows_edits(*old(set), *set, edits@, end as int, key),
        decreases edits@.len() - end,
    {
        let (key, wanted) = edits[end];
        let ghost before = *set;
        let found = set_probe(set, &key);
        proof { standard_holds(before, key, found); }
        let changed = if wanted {
            let fresh = set_enter(set, key);
            proof { standard_enter(before, *set, key, fresh); }
            fresh
        } else {
            let removed = set_leave(set, &key);
            proof { standard_leave(before, *set, key, removed); }
            removed
        };
        assert(changed == (found != wanted));
        proof {
            assert forall|other: S| #[trigger] follows_edits(*old(set), *set, edits@, end + 1, other) by {
                if key == other {
                    assert(set.has(key) == wanted);
                    assert(source_of_answer(edits@, end + 1, other, old(set).has(other), set.has(other), end as int));
                } else {
                    assert(set.has(other) == before.has(other));
                    assert(follows_edits(*old(set), before, edits@, end as int, other));
                    let at = choose|at: int| #[trigger] source_of_answer(
                        edits@, end as int, other, old(set).has(other), before.has(other), at);
                    assert forall|j: int| at < j < end + 1 implies (#[trigger] edits@[j]).0 != other by {
                        if j == end { assert(edits@[j].0 == key); }
                    }
                    assert(source_of_answer(edits@, end + 1, other, old(set).has(other), set.has(other), at));
                }
            }
        }
        end += 1;
    }
}

/// A borrowed key of bytes is looked up and stored under its own bytes. A `Vec` promises no equal structure after a clone,
/// and an order of the bytes asks for none.
pub proof fn lent_bytes_are_the_bytes(key: &Vec<u8>, name: Vec<u8>)
    requires <&Vec<u8> as Lent<Vec<u8>>>::lent(key, name),
    ensures name@ == key@,
{
    if strictly_cloned::<Vec<u8>>(*key, name) {
        assert(name.len() == key.len());
        assert forall|i: int| 0 <= i < key@.len() implies #[trigger] name@[i] == key@[i] by {
            assert(cloned::<u8>((*key)[i], name[i]));
        }
        assert(name@ =~= key@);
    }
}

/// Behind a prefix the bytes are the same too, and the prefix is the caller's own.
pub proof fn a_lent_pair_keeps_its_prefix_and_bytes<A>(prefix: A, key: &Vec<u8>, name: (A, Vec<u8>))
    requires <(A, &Vec<u8>) as Lent<(A, Vec<u8>)>>::lent((prefix, key), name),
    ensures
        name.0 == prefix,
        name.1@ == key@,
{
    lent_bytes_are_the_bytes(key, name.1);
}

/// Where a clone is the same value, the key that is lent is the stored key itself, alone and behind a prefix.
pub proof fn a_faithful_clone_lends_the_stored_key<A, T: Clone>(prefix: A, key: &T, alone: T, paired: (A, T))
    requires
        obeys_clone_eq::<T>(),
        <&T as Lent<T>>::lent(key, alone),
        <(A, &T) as Lent<(A, T)>>::lent((prefix, key), paired),
    ensures
        alone == <&T as Stored<T>>::stored(key),
        paired == <(A, &T) as Stored<(A, T)>>::stored((prefix, key)),
{
    assert(cloned::<T>(*key, alone));
    assert(cloned::<T>(*key, paired.1));
}

/// A borrowed lookup and its owned insert reach the same name when the key clones faithfully.
fn borrowed_key_round_trip<S: Ord + Clone>(set: &mut BTreeSet<S>, key: &S) -> (answers: (bool, bool, bool))
    requires
        obeys_cmp::<S>(), obeys_cmp_concrete_eq::<S>(), btree_set_inv(old(set)), obeys_clone_eq::<S>(),
    ensures
        btree_set_inv(final(set)),
        answers.0 == old(set).has(key),
        answers.1 == !answers.0 && answers.2,
        forall|other: &S| #[trigger] final(set).has(other) == (old(set).has(other) && other != key),
{
    let owned = stored_key(key);
    proof { assert(cloned::<S>(*key, owned)); }
    standard_enter_then_leave::<S, &S>(set, owned, key, Ghost(key))
}

/// Only the suffix is cloned. Another prefix of that suffix keeps its membership.
fn borrowed_pair_round_trip<A: Ord + Copy, T: Ord + Clone>(
    set: &mut BTreeSet<(A, T)>, prefix: A, suffix: &T,
) -> (answers: (bool, bool, bool))
    requires
        obeys_cmp::<(A, T)>(), obeys_cmp_concrete_eq::<(A, T)>(), btree_set_inv(old(set)), obeys_clone_eq::<T>(),
    ensures
        btree_set_inv(final(set)),
        answers.0 == old(set).has((prefix, suffix)),
        answers.1 == !answers.0 && answers.2,
        forall|other: (A, &T)| #[trigger] final(set).has(other) == (old(set).has(other) && other != (prefix, suffix)),
{
    let key = stored_pair((prefix, suffix));
    let probe = stored_pair((prefix, suffix));
    proof {
        assert(cloned::<T>(*suffix, key.1));
        assert(cloned::<T>(*suffix, probe.1));
        assert(key.1 == *suffix);
        assert(key == probe);
    }
    standard_enter_then_leave::<(A, T), (A, &T)>(set, key, &probe, Ghost((prefix, suffix)))
}

/// The calendar and the marks say of every key what its entry says.
pub open spec fn in_step<A, K, Times: Contained<(A, K)>, Marks: Contained<K>>(says: spec_fn(K) -> Noted<A>, times: Times, marks: Marks) -> bool {
    forall|key: K| notes(times, marks, key, #[trigger] says(key))
}

pub open spec fn with<A, K>(says: spec_fn(K) -> Noted<A>, key: K, now: Noted<A>) -> spec_fn(K) -> Noted<A> {
    |other: K| if other == key { now } else { says(other) }
}

// LAW: a change of one entry leaves the index in step with every entry. So a counter that is owed stands under the time when
// it is due, and a place that counts nothing under the time since when.
fn a_change_of_one_entry_keeps_the_index<A: Copy, K: Copy, Times: Members<(A, K)>, Marks: Members<K>>(
    Ghost(says): Ghost<spec_fn(K) -> Noted<A>>, times: &mut Times, marks: &mut Marks, key: K, was: Noted<A>, now: Noted<A>,
)
    requires in_step(says, *old(times), *old(marks)), was == says(key),
    ensures in_step(with(says, key, now), *final(times), *final(marks)),
{
    renote(times, marks, key, was, now);
    proof {
        let next = with(says, key, now);
        assert forall|other: K| notes(*times, *marks, other, #[trigger] next(other)) by {
            if other != key {
                assert(notes(*old(times), *old(marks), other, says(other)));
                let after = (*times, *marks);
                let before = (*old(times), *old(marks));
                assert forall|at: A| #[trigger] times.has((at, other)) <==> next(other).at == Some(at) by {
                    assert(after.0.has((at, other)) == before.0.has((at, other)));
                    assert(times.has((at, other)) == old(times).has((at, other)));
                }
                assert(after.1.has(other) == before.1.has(other));
                assert(marks.has(other) == old(marks).has(other));
            }
        }
    }
}

/// Removing the last member and repopulating its group obeys the same order as edits of a surviving group.
fn two_memberships<G: Copy, T: Copy, S: Grouped<T>, M: Rows<G, S>>(
    map: &mut M, first: (G, T, bool), second: (G, T, bool),
)
    requires no_empty_list::<G, T, S, M>(*old(map)),
    ensures
        no_empty_list::<G, T, S, M>(*final(map)),
        forall|group: G, item: T| #[trigger] listed(*final(map), group, item) ==
            if group == second.0 && item == second.1 { second.2 }
            else if group == first.0 && item == first.1 { first.2 }
            else { listed(*old(map), group, item) },
        forall|group: G| group != first.0 && group != second.0 ==>
            #[trigger] final(map).held(group) == old(map).held(group),
{
    list_under::<G, T, S, M>(map, first.0, first.1, first.2);
    list_under::<G, T, S, M>(map, second.0, second.1, second.2);
}

/// Every group that survives the edits has a witness.
proof fn group_witness<G, T, S: Contained<T>, M: Shown<G, S>>(map: M, group: G) -> (item: T)
    requires no_empty_list::<G, T, S, M>(map), map.held(group) is Some,
    ensures listed(map, group, item),
{
    let list = map.held(group)->Some_0;
    assert(exists|one: T| list.has(one));
    choose|one: T| list.has(one)
}

/// Project the edit stream onto one membership, including its answer before the first edit.
spec fn membership_after<G, T>(edits: Seq<(G, T, bool)>, group: G, item: T, initial: bool) -> bool {
    edits.fold_left(initial, |present: bool, edit: (G, T, bool)|
        if edit.0 == group && edit.1 == item { edit.2 } else { present })
}

/// Repeated edits can remove and recreate groups.
/// A group exists precisely when at least one of its members survives the entire prefix.
fn group_history<G: Copy, T: Copy, S: Grouped<T>, M: Rows<G, S>>(map: &mut M, edits: &[(G, T, bool)])
    requires no_empty_list::<G, T, S, M>(*old(map)),
    ensures
        no_empty_list::<G, T, S, M>(*final(map)),
        forall|g: G, t: T| #[trigger] listed(*final(map), g, t)
            == membership_after(edits@, g, t, listed(*old(map), g, t)),
        forall|g: G| (#[trigger] final(map).held(g)) is Some <==>
            (exists|t: T| #[trigger] membership_after(edits@, g, t, listed(*old(map), g, t))),
{
    let mut end = 0usize;
    while end < edits.len()
        invariant
            end <= edits@.len(),
            no_empty_list::<G, T, S, M>(*map),
            forall|g: G, t: T| #[trigger] listed(*map, g, t)
                == membership_after(edits@.take(end as int), g, t, listed(*old(map), g, t)),
        decreases edits@.len() - end,
    {
        let (group, item, stands) = edits[end];
        let ghost before = *map;
        list_under::<G, T, S, M>(map, group, item, stands);
        proof {
            let prefix = edits@.take(end as int);
            let next = edits@.take(end + 1);
            assert(next.drop_last() =~= prefix);
            assert(next.last() == (group, item, stands));
            assert forall|g: G, t: T| #[trigger] listed(*map, g, t)
                == membership_after(next, g, t, listed(*old(map), g, t)) by {
                reveal_with_fuel(Seq::fold_left, 2);
                assert(listed(before, g, t) == membership_after(prefix, g, t, listed(*old(map), g, t)));
                assert(listed(*map, g, t) == if g == group && t == item { stands } else { listed(before, g, t) });
            }
        }
        end += 1;
    }
    proof {
        assert(edits@.take(end as int) =~= edits@);
        assert forall|g: G| (#[trigger] map.held(g)) is Some <==>
            (exists|t: T| #[trigger] membership_after(edits@, g, t, listed(*old(map), g, t))) by {
            if map.held(g) is Some {
                let t = group_witness::<G, T, S, M>(*map, g);
                assert(membership_after(edits@, g, t, listed(*old(map), g, t)));
            } else {
                assert forall|t: T| !#[trigger] membership_after(edits@, g, t, listed(*old(map), g, t)) by {
                    assert(!listed(*map, g, t));
                }
            }
        }
    }
}

/// Two distinct membership decisions commute, including when both touch the same group.
/// Only their membership and group presence must agree.
fn independent_memberships_commute<G: Copy, T: Copy, S: Grouped<T>, M: Rows<G, S>>(
    left: &mut M, right: &mut M, first: (G, T, bool), second: (G, T, bool),
)
    requires
        first.0 != second.0 || first.1 != second.1,
        no_empty_list::<G, T, S, M>(*old(left)),
        no_empty_list::<G, T, S, M>(*old(right)),
        forall|group: G, item: T| #[trigger] listed(*old(left), group, item) == listed(*old(right), group, item),
    ensures
        no_empty_list::<G, T, S, M>(*final(left)),
        no_empty_list::<G, T, S, M>(*final(right)),
        forall|group: G, item: T| #[trigger] listed(*final(left), group, item) == listed(*final(right), group, item),
        forall|group: G| (#[trigger] final(left).held(group)) is Some <==> (final(right).held(group) is Some),
{
    two_memberships::<G, T, S, M>(left, first, second);
    two_memberships::<G, T, S, M>(right, second, first);
    proof {
        assert forall|group: G, item: T| #[trigger] listed(*left, group, item) == listed(*right, group, item) by {
            assert(listed(*old(left), group, item) == listed(*old(right), group, item));
        }
        assert forall|group: G| (#[trigger] left.held(group)) is Some <==> (right.held(group) is Some) by {
            if left.held(group) is Some {
                let item = group_witness::<G, T, S, M>(*left, group);
                assert(listed(*right, group, item));
            }
            if right.held(group) is Some {
                let item = group_witness::<G, T, S, M>(*right, group);
                assert(listed(*left, group, item));
            }
        }
    }
}

// LAW: a caller that names every group whose answer changed has the item listed exactly where it stands now. So an erase finds
// every place that counts a row, and no place that counts it no more.
fn a_row_is_found_where_it_counts<G, T: Copy, S: Grouped<T>, M: Rows<G, S>, Stands: Fn(&G) -> bool>(
    map: &mut M, item: T, changed: Vec<G>, stands: Stands, Ghost(before): Ghost<spec_fn(G) -> bool>, Ghost(after): Ghost<spec_fn(G) -> bool>,
)
    requires
        no_empty_list::<G, T, S, M>(*old(map)),
        forall|group: G| #[trigger] listed(*old(map), group, item) == before(group),
        forall|group: G| !#[trigger] changed@.contains(group) ==> before(group) == after(group),
        forall|group: &G| #[trigger] stands.requires((group,)),
        forall|group: &G, out: bool| #[trigger] stands.ensures((group,), out) ==> out == after(*group),
    ensures
        forall|group: G| #[trigger] listed(*final(map), group, item) == after(group),
        forall|group: G| !changed@.contains(group) ==> #[trigger] final(map).held(group) == old(map).held(group),
        forall|group: G| (#[trigger] final(map).held(group)) is Some <==>
            after(group) || (exists|other: T| other != item && #[trigger] listed(*old(map), group, other)),
        forall|group: G, other: T| other != item ==> #[trigger] listed(*final(map), group, other) == listed(*old(map), group, other),
{
    let ghost named = changed@;
    relist(map, item, changed, stands);
    proof {
        assert forall|group: G| #[trigger] listed(*map, group, item) == after(group) by {
            if named.contains(group) {
                assert(stands.ensures((&group,), listed(*map, group, item)));
            } else {
                assert(listed(*old(map), group, item) == before(group));
            }
        }
        assert forall|group: G| (#[trigger] map.held(group)) is Some <==>
            (after(group) || (exists|other: T| other != item && #[trigger] listed(*old(map), group, other))) by {
            assert(listed(*map, group, item) == after(group));
            if let Some(list) = map.held(group) {
                assert(exists|one: T| list.has(one));
                let one = choose|one: T| list.has(one);
                assert(listed(*map, group, one));
                if one != item { assert(listed(*old(map), group, one)); }
            } else {
                assert forall|other: T| other != item implies !#[trigger] listed(*old(map), group, other) by {
                    assert(!listed(*map, group, other));
                }
            }
        }
    }
}

}
