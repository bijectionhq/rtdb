// What a reader of another table concludes from a definition.

use crate::keyed::{
    Edited, Ordered, Rows, Shown, Stored, alter, between, change_one, defined_entry, map_probe, map_replace, only, owned, picked, rejected,
    window_result,
};
use std::collections::BTreeMap;
use vstd::{laws_cmp::{obeys_cmp, obeys_cmp_concrete_eq}, prelude::*, std_specs::btree::*};

verus! {

/// The range provider supplies each in-range entry, in order, and no others.
/// The scan supplies the decision at the returned key and at every earlier key.
pub proof fn ordered_search<K: Ordered, V, M: Shown<K, V>, T: Fn(&K, &V) -> bool>(
    map: M, after: Option<&K>, through: Option<&K>, entries: Seq<(&K, &V)>, test: T, found: Option<(&K, &V)>,
)
    requires
        picked(test, entries, found),
        forall|i: int| 0 <= i < entries.len() ==> {
            &&& map.held(*(#[trigger] entries[i]).0) == Some(*entries[i].1)
            &&& between(after, through, *entries[i].0)
        },
        forall|k: K| #[trigger] map.held(k) is Some && between(after, through, k)
            ==> exists|j: int| 0 <= j < entries.len() && *(#[trigger] entries[j]).0 == k,
        forall|i: int, j: int| 0 <= i < entries.len() && 0 <= j < entries.len()
            && (#[trigger] entries[j]).0.below((#[trigger] entries[i]).0) ==> j < i,
    ensures match found {
        Some((key, value)) => {
            &&& map.held(*key) == Some(*value) && between(after, through, *key)
            &&& call_ensures(test, (key, value), true)
            &&& forall|k: K| #[trigger] map.held(k) is Some && between(after, through, k) && k.below(key)
                ==> call_ensures(test, (&k, &map.held(k)->Some_0), false)
        },
        None => forall|k: K| #[trigger] map.held(k) is Some && between(after, through, k)
            ==> call_ensures(test, (&k, &map.held(k)->Some_0), false),
    },
{
    let stop = match found {
        Some(entry) => {
            let at = choose|i: int| 0 <= i < entries.len() && #[trigger] rejected(test, entries, i)
                && entry == entries[i] && call_ensures(test, entry, true);
            assert(map.held(*entry.0) == Some(*entry.1));
            assert(between(after, through, *entry.0));
            at
        },
        None => entries.len() as int,
    };
    assert(rejected(test, entries, stop));
    assert forall|k: K| #[trigger] map.held(k) is Some && between(after, through, k)
        && (found matches Some(entry) ==> k.below(entry.0))
        implies call_ensures(test, (&k, &map.held(k)->Some_0), false) by {
        let j = choose|j: int| 0 <= j < entries.len() && *(#[trigger] entries[j]).0 == k;
        assert(j < stop);
        assert(map.held(k) == Some(*entries[j].1));
        assert(call_ensures(test, entries[j], false));
    }
}

/// A hit supplies the stored value at an in-range key and satisfies the caller's predicate.
proof fn window_hit<K: Ord + Ordered, V, T: Fn(&K, &V) -> bool>(
    map: &BTreeMap<K, V>, after: Option<&K>, through: Option<&K>, test: T, key: &K, value: &V,
    accepts: spec_fn(K, V) -> bool,
)
    requires
        window_result(map, after, through, test, Some((key, value))),
        forall|k: &K, v: &V, out: bool| #[trigger] call_ensures(test, (k, v), out) ==> out == accepts(*k, *v),
    ensures
        map.held(*key) == Some(*value),
        between(after, through, *key),
        accepts(*key, *value),
{
    assert(call_ensures(test, (key, value), true));
}

/// Any passing candidate rules out both a miss and a hit at a later key.
proof fn window_cannot_skip_match<K: Ord + Ordered, V, T: Fn(&K, &V) -> bool>(
    map: &BTreeMap<K, V>, after: Option<&K>, through: Option<&K>, test: T, found: Option<(&K, &V)>,
    candidate: K, value: V, accepts: spec_fn(K, V) -> bool,
)
    requires
        window_result(map, after, through, test, found),
        forall|k: &K, v: &V, out: bool| #[trigger] call_ensures(test, (k, v), out) ==> out == accepts(*k, *v),
        map.held(candidate) == Some(value),
        between(after, through, candidate),
        accepts(candidate, value),
    ensures match found {
        Some((key, _)) => !candidate.below(key),
        None => false,
    },
{
    assert(!call_ensures(test, (&candidate, &value), false));
}

/// A stored-key view reads entries through the caller's owned, borrowed or paired names.
spec fn reads_as<S, K: Stored<S>, V, M: Shown<K, V>>(map: M, entries: Map<S, V>) -> bool {
    forall|key: K| #[trigger] map.held(key) == {
        let name = <K as Stored<S>>::stored(key);
        if entries.contains_key(name) { Some(entries[name]) } else { None }
    }
}

/// A borrowed probe at the converted key yields the caller's entry, including absence.
proof fn persistent_get<S, K: Stored<S>, V, M: Shown<K, V>>(
    map: M, entries: Map<S, V>, key: K, name: S, found: Option<&V>,
)
    requires
        reads_as::<S, K, V, M>(map, entries),
        name == <K as Stored<S>>::stored(key),
        match found {
            Some(value) => entries.contains_key(name) && entries[name] == *value,
            None => !entries.contains_key(name),
        },
    ensures map.held(key) == owned(found),
{
}

/// Both insert and remove displace the old value and change only this name.
/// The persistent collection supplies the effect in stored keys, including the returned value.
proof fn persistent_edit<S, K: Stored<S>, V, M: Shown<K, V>>(
    before: M, after: M, entries: Map<S, V>, key: K, name: S, made: Option<V>, displaced: Option<V>,
)
    requires
        reads_as::<S, K, V, M>(before, entries),
        name == <K as Stored<S>>::stored(key),
        displaced == if entries.contains_key(name) { Some(entries[name]) } else { None },
        reads_as::<S, K, V, M>(after, match made {
            Some(value) => entries.insert(name, value),
            None => entries.remove(name),
        }),
    ensures
        displaced == before.held(key),
        only(before, after, key, made),
{
    assert forall|other: K| #[trigger] after.held(other)
        == defined_entry(key, other, before.held(other), made) by {
        <K as Stored<S>>::same_name(key, other);
        let probe = <K as Stored<S>>::stored(other);
        assert(before.held(other) == if entries.contains_key(probe) { Some(entries[probe]) } else { None });
        match made {
            Some(value) => { assert(entries.insert(name, value)[name] == value); },
            None => { assert(!entries.remove(name).contains_key(name)); },
        }
    }
}

/// Exactly the point update in the standard map view satisfies the table frame.
pub proof fn standard_map_frame<K: Ord, V>(before: BTreeMap<K, V>, after: BTreeMap<K, V>, key: K, made: Option<V>)
    ensures only(before, after, key, made) <==> after@ == match made {
        Some(value) => before@.insert(key, value),
        None => before@.remove(key),
    },
{
    let edited = match made { Some(value) => before@.insert(key, value), None => before@.remove(key) };
    if only(before, after, key, made) {
        assert(after@ =~= edited) by {
            assert forall|k: K| #[trigger] after@.dom().contains(k) == edited.dom().contains(k) by {
                assert(after.held(k) == if k == key { made } else { before.held(k) });
            }
            assert(after@.dom() =~= edited.dom());
            assert forall|k: K| after@.contains_key(k) implies #[trigger] after@[k] == edited[k] by {
                assert(after.held(k) == if k == key { made } else { before.held(k) });
            }
        }
    }
    if after@ == edited {
        assert(after.held(key) == made);
        assert forall|k: K| #[trigger] after.held(k) == if k == key { made } else { before.held(k) } by {}
    }
}

/// Convert the library's borrowed result into the entry used by a change.
pub proof fn standard_get<K: Ord, V>(map: BTreeMap<K, V>, key: K, found: Option<&V>)
    requires
        obeys_cmp::<K>(), obeys_cmp_concrete_eq::<K>(), btree_map_inv(&map),
        btree_map_get_ensures(&map, &key, found),
    ensures owned(found) == map.held(key),
{
    lemma_btree_map_get_ensures_if_obeys_cmp_concrete_eq(&map, &key, found);
}

/// Replacing an entry gives back its exact old value and leaves a valid map for the next lookup.
pub proof fn standard_set<K: Ord, V>(before: BTreeMap<K, V>, after: BTreeMap<K, V>, key: K, made: V, previous: Option<V>)
    requires
        obeys_cmp::<K>(), obeys_cmp_concrete_eq::<K>(), btree_map_inv(&before),
        btree_map_insert_ensures(&before, &after, key, made, previous),
    ensures
        btree_map_inv(&after),
        previous == before.held(key),
        only(before, after, key, Some(made)),
{
    lemma_btree_map_insert_ensures_if_obeys_cmp_concrete_eq(&before, &after, key, made, previous);
    assert(previous == before.held(key));
    standard_map_frame(before, after, key, Some(made));
}

/// Read any key through the shipped lookup after replacing an entry through the shipped insert.
/// The returned old value and the observed frame both concern the same pre-state.
fn standard_read_after_replace<K: Ord, V>(
    map: &mut BTreeMap<K, V>, key: K, made: V, probe: &K,
) -> (previous: Option<V>)
    requires obeys_cmp::<K>(), obeys_cmp_concrete_eq::<K>(), btree_map_inv(old(map)),
    ensures
        previous == old(map).held(key),
        btree_map_inv(final(map)),
        only(*old(map), *final(map), key, Some(made)),
{
    let ghost before = *map;
    let previous = map_replace(map, key, made);
    proof { standard_set(before, *map, key, made, previous); }
    let found = map_probe(map, probe);
    proof {
        standard_get(*map, *probe, found);
        assert(owned(found) == if *probe == key { Some(made) } else { before.held(*probe) });
    }
    previous
}

/// One reader folds the definition frame over the prefix it has seen.
spec fn reader<K, V>(initial: Option<V>, key: K, edits: Seq<(K, V)>) -> Option<V> {
    edits.fold_left(initial, |held: Option<V>, edit: (K, V)| defined_entry(edit.0, key, held, Some(edit.1)))
}

/// Every overwrite reports the entry at the preceding cut, including on repeated keys.
/// A lookup of any key after the last edit sees the same sequence of frames as the fold.
fn standard_replacements<K: Ord + Copy, V: Copy>(map: &mut BTreeMap<K, V>, edits: &[(K, V)], probe: &K)
    requires obeys_cmp::<K>(), obeys_cmp_concrete_eq::<K>(), btree_map_inv(old(map)),
    ensures
        btree_map_inv(final(map)),
        forall|key: K| #[trigger] final(map).held(key) == reader(old(map).held(key), key, edits@),
{
    let mut end = 0usize;
    while end < edits.len()
        invariant
            end <= edits@.len(), obeys_cmp::<K>(), obeys_cmp_concrete_eq::<K>(), btree_map_inv(map),
            forall|key: K| #[trigger] map.held(key) == reader(old(map).held(key), key, edits@.take(end as int)),
        decreases edits@.len() - end,
    {
        let (key, made) = edits[end];
        let ghost before = *map;
        let previous = standard_read_after_replace(map, key, made, probe);
        proof {
            let prefix = edits@.take(end as int);
            let next = edits@.take(end + 1);
            assert(previous == reader(old(map).held(key), key, prefix));
            assert(next.drop_last() =~= prefix);
            assert(next.last() == (key, made));
            assert forall|other: K| #[trigger] map.held(other) == reader(old(map).held(other), other, next) by {
                reveal_with_fuel(Seq::fold_left, 2);
                assert(before.held(other) == reader(old(map).held(other), other, prefix));
                assert(map.held(other) == defined_entry(key, other, before.held(other), Some(made)));
            }
        }
        end += 1;
    }
    assert(edits@.take(end as int) =~= edits@);
}

/// The second edit reads the first result on a repeated key, including a deletion.
/// Its write takes precedence exactly at its own key.
fn two_edits_in_order<K: Copy, V, M: Rows<K, V>, F: FnOnce(Option<V>) -> Option<V>, G: FnOnce(Option<V>) -> Option<V>>(
    rows: &mut M, first: K, second: K, head: F, tail: G,
)
    requires
        call_requires(head, (old(rows).held(first),)),
        forall|held: Option<V>| #[trigger] call_requires(tail, (held,)),
    ensures
        exists|made: Option<V>| {
            &&& #[trigger] call_ensures(head, (old(rows).held(first),), made)
            &&& call_ensures(tail, (defined_entry(first, second, old(rows).held(second), made),), final(rows).held(second))
            &&& forall|other: K| #[trigger] final(rows).held(other) ==
                defined_entry(second, other, defined_entry(first, other, old(rows).held(other), made), final(rows).held(second))
        },
{
    alter(rows, first, head);
    let ghost middle = *rows;
    let ghost made = middle.held(first);
    alter(rows, second, tail);
    proof {
        assert(call_ensures(head, (old(rows).held(first),), made));
        assert(middle.held(second) == defined_entry(first, second, old(rows).held(second), made));
        assert(call_ensures(tail, (middle.held(second),), rows.held(second)));
        assert forall|other: K| #[trigger] rows.held(other) ==
            defined_entry(second, other, defined_entry(first, other, old(rows).held(other), made), rows.held(second)) by {
            assert(middle.held(other) == defined_entry(first, other, old(rows).held(other), made));
        }
    }
}

/// Whether it is taken or refused, a change of the entry of `table` leaves the entry of `other`.
pub fn a_change_leaves_every_other_table<K: Copy, L, E, M: Edited<K, L>, Change: FnOnce(Option<&L>) -> Result<L, E>>(
    tables: &mut M, table: K, change: Change, other: Ghost<K>,
)
    requires
        other@ != table,
        forall|held: Option<&L>| #[trigger] call_requires(change, (held,)),
    ensures final(tables).held(other@) == old(tables).held(other@),
{
    let done = change_one(tables, table, change);
}

/// A change whose only refusal is a duplicate cannot report a duplicate for an absent entry.
pub fn absent_is_not_duplicate<K: Copy, V, M: Edited<K, V>, Change: FnOnce(Option<&V>) -> Result<V, ()>>(
    tables: &mut M, table: K, change: Change,
) -> (out: Result<(), ()>)
    requires
        old(tables).held(table) is None,
        forall|held: Option<&V>| #[trigger] call_requires(change, (held,)),
        !call_ensures(change, (None::<&V>,), Err::<V, ()>(())),
    ensures out is Ok,
{
    change_one(tables, table, change)
}

}
