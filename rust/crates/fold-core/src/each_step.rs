//! A walk that asks one step about each entry of a map, and gives the state that the step leaves on to the next entry.
//!
//! The drivers that go over the tables of a mask call a proved step for each table. [`each_entry`] says that the walk around that
//! step asks it once about every table. What holds of an entry once the step took it, and stays when it takes another, then holds
//! of every entry at the end ([`each_is_served`]).
//!
//! [`led`] is the form in which a contract says that a step was asked about the items of a list, one after the other.
//!
//! Verus area `each_entry`.
#![allow(unexpected_cfgs)]

use std::collections::BTreeMap;

#[cfg(verus_keep_ghost)]
use vstd::{laws_cmp::obeys_cmp, prelude::*, std_specs::{btree::*, iter::IteratorSpec}};

#[cfg(verus_keep_ghost)]
verus! {

broadcast use axiom_key_obeys_cmp_spec_meaning;

/// The step took `start` to `end` when it was asked about each item once, in the order of the list.
#[verifier::opaque]
pub open spec fn led<A, T, E, F: Fn(A, T) -> Result<A, E>>(step: F, start: A, end: A, items: Seq<T>) -> bool
    decreases items.len(),
{
    if items.len() == 0 {
        start == end
    } else {
        exists|mid: A| led(step, start, mid, items.drop_last()) && #[trigger] call_ensures(step, (mid, items.last()), Ok::<A, E>(end))
    }
}

pub proof fn nothing_led<A, T, E, F: Fn(A, T) -> Result<A, E>>(step: F, start: A)
    ensures led(step, start, start, Seq::<T>::empty()),
{
    reveal_with_fuel(led, 1);
}

pub proof fn one_more_step<A, T, E, F: Fn(A, T) -> Result<A, E>>(step: F, start: A, mid: A, end: A, items: Seq<T>, item: T)
    requires led(step, start, mid, items), call_ensures(step, (mid, item), Ok::<A, E>(end)),
    ensures led(step, start, end, items.push(item)),
{
    reveal_with_fuel(led, 1);
    assert(items.push(item).drop_last() =~= items);
    assert(items.push(item).last() == item);
}

/// The step serves an item when it takes it, and leaves every item served that was.
pub open spec fn serves_each<A, T, E, F: Fn(A, T) -> Result<A, E>>(step: F, served: spec_fn(T, A) -> bool) -> bool {
    &&& forall|state: A, item: T, next: A| #[trigger] call_ensures(step, (state, item), Ok::<A, E>(next)) ==> served(item, next)
    &&& forall|state: A, item: T, next: A, other: T| #[trigger] call_ensures(step, (state, item), Ok::<A, E>(next)) && #[trigger] served(other, state)
        ==> served(other, next)
}

/// What each step gives its item and no step takes away holds of every item at the end.
pub proof fn each_is_served<A, T, E, F: Fn(A, T) -> Result<A, E>>(
    step: F, start: A, end: A, items: Seq<T>, served: spec_fn(T, A) -> bool,
)
    requires led(step, start, end, items), serves_each(step, served),
    ensures forall|i: int| 0 <= i < items.len() ==> served(#[trigger] items[i], end),
    decreases items.len(),
{
    reveal_with_fuel(led, 1);
    if items.len() > 0 {
        let mid = choose|mid: A| led(step, start, mid, items.drop_last()) && #[trigger] call_ensures(step, (mid, items.last()), Ok::<A, E>(end));
        each_is_served(step, start, mid, items.drop_last(), served);
        assert forall|i: int| 0 <= i < items.len() implies served(#[trigger] items[i], end) by {
            if i < items.len() - 1 {
                assert(items.drop_last()[i] == items[i]);
                assert(served(items[i], mid));
            }
        }
    }
}

/// What every step raises by one rises by the number of items: no item is asked about twice.
pub proof fn each_counts_once<A, T, E, F: Fn(A, T) -> Result<A, E>>(step: F, start: A, end: A, items: Seq<T>, count: spec_fn(A) -> int)
    requires
        led(step, start, end, items),
        forall|state: A, item: T, next: A| #[trigger] call_ensures(step, (state, item), Ok::<A, E>(next)) ==> count(next) == count(state) + 1,
    ensures count(end) == count(start) + items.len(),
    decreases items.len(),
{
    reveal_with_fuel(led, 1);
    if items.len() > 0 {
        let mid = choose|mid: A| led(step, start, mid, items.drop_last()) && #[trigger] call_ensures(step, (mid, items.last()), Ok::<A, E>(end));
        each_counts_once(step, start, mid, items.drop_last(), count);
    }
}

/// The list has every entry of the map, and each once.
pub open spec fn entries_of<K, V>(items: Seq<(&K, &V)>, map: Map<K, V>) -> bool {
    &&& items.len() == map.dom().len()
    &&& forall|i: int| 0 <= i < items.len() ==> map.contains_key(*(#[trigger] items[i]).0) && map[*items[i].0] == *items[i].1
    &&& forall|key: K| #[trigger] map.contains_key(key) ==> exists|i: int| 0 <= i < items.len() && *(#[trigger] items[i]).0 == key
}

proof fn a_walk_has_each_entry<K, V>(all: Seq<(&K, &V)>, map: Map<K, V>)
    requires
        all.len() == map.dom().len(),
        forall|k: int| 0 <= k < all.len() ==> #[trigger] map.contains_key(*all[k].0) && map[*all[k].0] == *all[k].1,
        forall|key: K| #[trigger] map.contains_key(key) ==> all.contains((&key, &map[key])),
    ensures entries_of(all, map),
{
    assert forall|i: int| 0 <= i < all.len() implies map.contains_key(*(#[trigger] all[i]).0) && map[*all[i].0] == *all[i].1 by {
        let _ = map.contains_key(*all[i].0);
    }
    assert forall|key: K| #[trigger] map.contains_key(key) implies exists|i: int| 0 <= i < all.len() && *(#[trigger] all[i]).0 == key by {
        let k = choose|k: int| 0 <= k < all.len() && all[k] == (&key, &map[key]);
        assert(*all[k].0 == key);
    }
}

}

/// Asks `step` about each entry of `map` once, in the order of the keys. The first refusal ends the walk.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        obeys_cmp::<K>(), btree_map_inv(map),
        forall|state: A, entry: (&'a K, &'a V)| #[trigger] call_requires(step, (state, entry)),
    ensures
        out matches Ok(end) ==> exists|items: Seq<(&'a K, &'a V)>| #[trigger] led(step, start, end, items) && entries_of(items, map@),
        out matches Err(refused) ==> exists|state: A, entry: (&'a K, &'a V)| #[trigger] call_ensures(step, (state, entry), Err::<A, E>(refused))
            && map@.contains_key(*entry.0) && map@[*entry.0] == *entry.1,
))]
pub(crate) fn each_entry<'a, K: Ord, V, A, E, F: Fn(A, (&'a K, &'a V)) -> Result<A, E>>(
    map: &'a BTreeMap<K, V>, start: A, step: F,
) -> Result<A, E> {
    let walk = map.iter();
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost all = walk.remaining(); let ghost first = start; }
    let mut state = start;
    #[cfg(verus_keep_ghost)]
    proof! {
        a_walk_has_each_entry(all, map@);
        nothing_led::<A, (&'a K, &'a V), E, F>(step, first);
        assert(all.take(0) =~= Seq::empty());
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            first == start, iter.seq() == all, entries_of(all, map@),
            forall|state: A, entry: (&'a K, &'a V)| #[trigger] call_requires(step, (state, entry)),
            led(step, first, state, all.take(iter.index@ as int)),
    ))]
    for entry in walk {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost was = state; let ghost upto = iter.index@ as int; }
        #[cfg(verus_keep_ghost)]
        proof! { assert(all[upto] == entry); }
        state = match step(state, entry) {
            Ok(next) => next,
            Err(refused) => return Err(refused),
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            one_more_step(step, first, was, state, all.take(upto), entry);
            assert(all.take(upto).push(entry) =~= all.take(upto + 1));
        }
    }
    let out = Ok(state);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(all.take(all.len() as int) =~= all);
        assert(out matches Ok(end) && led(step, start, end, all) && entries_of(all, map@));
    }
    out
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_walk_asks_about_each_entry_once_and_ends_with_the_first_refusal() {
        let map: BTreeMap<_, _> = [(1, 'a'), (2, 'b'), (3, 'c')].into();
        let told = |limit: i32| each_entry(&map, Vec::new(), |mut seen, (key, value)| {
            if *key > limit { return Err(seen); }
            seen.push((*key, *value));
            Ok(seen)
        });
        assert_eq!(told(3), Ok(vec![(1, 'a'), (2, 'b'), (3, 'c')]));
        assert_eq!(told(1), Err(vec![(1, 'a')]));
    }
}
