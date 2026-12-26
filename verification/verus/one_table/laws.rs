// What a reader of another table concludes from a definition.

use crate::keyed::{Rows, Shown, Tables, alter, change_one, defined_entry, map_probe, map_replace, only, owned};
use std::collections::BTreeMap;
use vstd::{laws_cmp::{obeys_cmp, obeys_cmp_concrete_eq}, prelude::*, std_specs::btree::*};

verus! {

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
pub fn a_change_leaves_every_other_table<K: Copy, L, E, M: Tables<K, L>, Change: FnOnce(Option<&L>) -> Result<L, E>>(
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
pub fn absent_is_not_duplicate<K: Copy, V, M: Tables<K, V>, Change: FnOnce(Option<&V>) -> Result<V, ()>>(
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
