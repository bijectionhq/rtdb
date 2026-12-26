//! Laws of the indexes that stand beside a map.

use crate::{
    keyed::{Contained, EmptyGroup, Grouped, Members, Rows, Shown, Stored, set_enter, set_leave, set_probe},
    keyed_index::{Noted, _VERUS_VERIFIED_relist, listed, no_empty_list, notes, relist, renote},
};
use std::collections::BTreeSet;
use vstd::{laws_cmp::{obeys_cmp, obeys_cmp_concrete_eq}, prelude::*, std_specs::btree::*};

verus! {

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
    let _done = #[verus_spec(with Ghost(after))] relist(map, item, changed, stands);
    proof {
        assert forall|group: G| #[trigger] listed(*map, group, item) == after(group) by {
            if !named.contains(group) { assert(listed(*old(map), group, item) == before(group)); }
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
