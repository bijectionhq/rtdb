//! The one form in which a proof speaks of a map and of a set by key.
//!
//! [`Tables`], [`Edited`], [`Rows`], [`Ascending`], [`Asked`] and [`Members`] say what is asked of the map or set behind them: it gives back what was put
//! into it, a change of one entry leaves the others, and a search between two bounds finds the lowest entry that passes a test.
//! The Verus areas `one_table` and `keyed_index` prove [`change_one`] and [`alter`], respectively.
//!
//! The shipped tree operations expose both the vstd relation and the exact edit or lookup it gives for lawful keys.
//! The map and set laws compose these operations over successive edits and borrowed names.
//! They require a valid tree and a lawful order in which only identical keys tie.
//! The three KeyOf implementations lend and store the caller's own key, or one whose borrowed component is a clone of it ([`Lent`]).
//! That holds of every key. What a clone keeps is a law of its type: a key of bytes keeps its bytes.
//! Applying these laws to an adapter still requires its tree and order premises.
//! Ordered range enumeration and the persistent collections remain premises.
//! The scan over those entries is checked separately by `one_table`.
//! The tests compare the adapters with a plain list.

#![allow(unexpected_cfgs)]

use std::collections::{BTreeMap, BTreeSet};
#[cfg(verus_keep_ghost)]
use vstd::{laws_cmp::{obeys_cmp, obeys_cmp_concrete_eq}, pervasive::{cloned, strictly_cloned}, prelude::*, std_specs::{btree::*, iter::IteratorSpec}};

/// A map whose copies share their entries, so a changed copy costs what it changes. Its laws are those stated below.
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
pub type SharedMap<K, V> = imbl::OrdMap<K, V>;

#[cfg(not(verus_keep_ghost))]
mod erased {
    pub trait Shown<K, V> {}
    impl<K, V, M> Shown<K, V> for M {}
    pub trait Contained<T> {}
    impl<T, S> Contained<T> for S {}
    pub trait Ordered {}
    impl<K> Ordered for K {}
    // Keep the erased marker closed over exactly the forms that prove coverage and injectivity.
    pub trait StoredForm<S> {}
    impl<T> StoredForm<T> for T {}
    impl<T> StoredForm<T> for &T {}
    impl<A, T> StoredForm<(A, T)> for (A, &T) {}
    pub trait Stored<S>: StoredForm<S> {}
    impl<S, T: StoredForm<S>> Stored<S> for T {}
    pub trait Lent<S>: Stored<S> {}
    impl<S, T: Stored<S>> Lent<S> for T {}
}
#[cfg(not(verus_keep_ghost))]
pub use erased::{Contained, Lent, Ordered, Shown, Stored};

#[cfg(verus_keep_ghost)]
verus! {
    pub trait Shown<K, V> {
        spec fn held(&self, key: K) -> Option<V>;
    }

    impl<K: Ord, V> Shown<K, V> for std::collections::BTreeMap<K, V> {
        open spec fn held(&self, key: K) -> Option<V> {
            if self@.contains_key(key) { Some(self@[key]) } else { None }
        }
    }

    pub trait Contained<T> {
        spec fn has(&self, item: T) -> bool;
    }

    /// Every stored entry has exactly one name, including when a caller borrows part of the key.
    pub trait Stored<S>: Sized {
        spec fn stored(self) -> S;
        proof fn covers(key: S)
            ensures exists|item: Self| #[trigger] <Self as Stored<S>>::stored(item) == key;
        proof fn same_name(left: Self, right: Self)
            ensures (<Self as Stored<S>>::stored(left) == <Self as Stored<S>>::stored(right)) == (left == right);
    }

    impl<T> Stored<T> for T {
        open spec fn stored(self) -> T { self }
        proof fn covers(key: T) { assert(<T as Stored<T>>::stored(key) == key); }
        proof fn same_name(left: T, right: T) {}
    }

    impl<T> Stored<T> for &T {
        open spec fn stored(self) -> T { *self }
        proof fn covers(key: T) { assert(<&T as Stored<T>>::stored(&key) == key); }
        proof fn same_name(left: Self, right: Self) {}
    }

    impl<A, T> Stored<(A, T)> for (A, &T) {
        open spec fn stored(self) -> (A, T) { (self.0, *self.1) }
        proof fn covers(key: (A, T)) {
            assert(<(A, &T) as Stored<(A, T)>>::stored((key.0, &key.1)) == key);
        }
        proof fn same_name(left: Self, right: Self) {}
    }

    /// Whether `name` can stand for this key in a call of the library. A borrowed component is lent itself or as its clone.
    pub trait Lent<S>: Stored<S> {
        spec fn lent(self, name: S) -> bool;
    }

    impl<T> Lent<T> for T {
        open spec fn lent(self, name: T) -> bool { name == self }
    }

    impl<T: Clone> Lent<T> for &T {
        open spec fn lent(self, name: T) -> bool { cloned::<T>(*self, name) }
    }

    impl<A, T: Clone> Lent<(A, T)> for (A, &T) {
        open spec fn lent(self, name: (A, T)) -> bool { name.0 == self.0 && cloned::<T>(*self.1, name.1) }
    }

    impl<S: Ord, T: Stored<S>> Contained<T> for BTreeSet<S> {
        open spec fn has(&self, item: T) -> bool { self@.contains(<T as Stored<S>>::stored(item)) }
    }

    pub trait Ordered {
        spec fn below(&self, other: &Self) -> bool;
    }

    pub open spec fn owned<V>(held: Option<&V>) -> Option<V> {
        match held { Some(value) => Some(*value), None => None }
    }

    /// `change` makes `made` from the entry `held`.
    pub open spec fn makes<V, E, Change: FnOnce(Option<&V>) -> Result<V, E>>(change: Change, held: Option<V>, made: V) -> bool {
        exists|given: Option<&V>| owned(given) == held && #[trigger] call_ensures(change, (given,), Ok::<V, E>(made))
    }

    /// What each reader sees after replacing one entry or removing it altogether.
    // lean-link: whole_change = RTDB.Transaction.WholeChange.moves
    pub open spec fn defined_entry<K, V>(table: K, other: K, held: Option<V>, made: Option<V>) -> Option<V> {
        if other == table { made } else { held }
    }

    /// `after` holds `made` for `key` (absent for `None`), and for every other key what `before` held.
    pub open spec fn only<K, V, M: Shown<K, V>>(before: M, after: M, key: K, made: Option<V>) -> bool {
        forall|other: K| #[trigger] after.held(other) == defined_entry(key, other, before.held(other), made)
    }

    /// `key` lies above `after` and at or below `through`. A bound that is None leaves that side open.
    pub open spec fn between<K: Ordered>(after: Option<&K>, through: Option<&K>, key: K) -> bool {
        &&& after matches Some(after) ==> after.below(&key)
        &&& through matches Some(through) ==> key.below(through) || key == *through
    }
}

/// The entries by key.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub trait Tables<K, V>: Shown<K, V> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures owned(out) == self.held(*key)))]
    fn get(&self, key: &K) -> Option<&V>;
}

/// Entries that can be replaced. A map that is only read makes no promise about a change.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub trait Edited<K, V>: Tables<K, V> {
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures forall|other: K| #[trigger] final(self).held(other)
            == if other == key { Some(made) } else { old(self).held(other) },
    ))]
    fn set(&mut self, key: K, made: V);
}

/// Entries that can go.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub trait Rows<K, V>: Edited<K, V> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == old(self).held(*key),
        forall|other: K| #[trigger] final(self).held(other) == if other == *key { None } else { old(self).held(other) },
    ))]
    fn take(&mut self, key: &K) -> Option<V>;
}

/// Entries that are searched in the order of their keys.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub trait Ascending<K: Ordered, V>: Tables<K, V> {
    /// The lowest entry above `after` and at or below `through` that passes `test`. A bound that is None leaves that side open.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires forall|key: &K, value: &V| #[trigger] test.requires((key, value)),
        ensures match out {
            Some((key, value)) => {
                &&& self.held(*key) == Some(*value) && between(after, through, *key) && test.ensures((key, value), true)
                &&& forall|other: K| #[trigger] self.held(other) is Some && between(after, through, other) && other.below(key)
                    ==> test.ensures((&other, &self.held(other)->Some_0), false)
            },
            None => forall|other: K| #[trigger] self.held(other) is Some && between(after, through, other)
                ==> test.ensures((&other, &self.held(other)->Some_0), false),
        },
    ))]
    fn first_where<'a, T: Fn(&K, &V) -> bool>(&'a self, after: Option<&K>, through: Option<&K>, test: T) -> Option<(&'a K, &'a V)>;
}

/// A set that says what it holds. One that is only changed makes no promise about a question.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub trait Asked<T>: Contained<T> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.has(*item)))]
    fn holds(&self, item: &T) -> bool;
}

/// A set whose items come and go.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub trait Members<T>: Contained<T> {
    /// Puts `item` in, and answers whether it was not there.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == !old(self).has(item),
        forall|other: T| #[trigger] final(self).has(other) == (old(self).has(other) || other == item),
    ))]
    fn enter(&mut self, item: T) -> bool;

    /// Takes `item` out, and answers whether it was there.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == old(self).has(*item),
        forall|other: T| #[trigger] final(self).has(other) == (old(self).has(other) && other != *item),
    ))]
    fn leave(&mut self, item: &T) -> bool;
}

/// A set that can be made empty, and says whether it is.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub trait EmptyGroup<T>: Contained<T> + Sized {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures forall|item: T| !#[trigger] out.has(item)))]
    fn none() -> Self;

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out ==> forall|item: T| !#[trigger] self.has(item),
        !out ==> exists|item: T| self.has(item),
    ))]
    fn is_none(&self) -> bool;
}

/// Group indexes need both membership edits and creation and removal of empty groups.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub trait Grouped<T>: Members<T> + EmptyGroup<T> {}
#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T, G> Grouped<T> for G where G: Members<T> + EmptyGroup<T> {}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<S, T> EmptyGroup<T> for BTreeSet<S>
where S: Ord, T: Stored<S> {
    fn none() -> Self { BTreeSet::new() }

    fn is_none(&self) -> bool {
        let empty = self.is_empty();
        #[cfg(verus_keep_ghost)]
        proof! {
            if !empty {
                if !(exists|key: S| self@.contains(key)) {
                    assert(self@ =~= Set::<S>::empty());
                }
                let key = choose|key: S| self@.contains(key);
                T::covers(key);
                let item = choose|item: T| <T as Stored<S>>::stored(item) == key;
                assert(self.has(item));
            }
        }
        empty
    }
}

#[cfg(all(verus_keep_ghost, feature = "verus"))]
verus! {
    impl Ordered for rtdb_value::timestamp::Timestamp {
        open spec fn below(&self, other: &Self) -> bool { self.0 < other.0 }
    }

    impl Ordered for crate::id::Iid {
        open spec fn below(&self, other: &Self) -> bool {
            rtdb_scalar::byte_order_keys::byte_order(self.0@, other.0@) == std::cmp::Ordering::Less
        }
    }

    impl<A: Ordered, B: Ordered> Ordered for (A, B) {
        open spec fn below(&self, other: &Self) -> bool {
            self.0.below(&other.0) || (self.0 == other.0 && self.1.below(&other.1))
        }
    }
}

#[cfg(verus_keep_ghost)]
verus! {
    broadcast use {
        lemma_btree_map_get_ensures_if_obeys_cmp_concrete_eq,
        lemma_btree_map_insert_ensures_if_obeys_cmp_concrete_eq,
        lemma_btree_set_contains_ensures_if_obeys_cmp_concrete_eq,
        lemma_btree_set_insert_ensures_if_obeys_cmp_concrete_eq,
        lemma_btree_set_remove_ensures_if_obeys_cmp_concrete_eq,
        vstd::laws_cmp::lemma_ref_obeys_cmp_spec,
    };
}

/// Keep the library relation even for keys for which the caller has yet to establish a lawful order.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        btree_map_get_ensures(map, key, out),
        obeys_cmp::<K>() && obeys_cmp_concrete_eq::<K>() && btree_map_inv(map)
            ==> owned(out) == map.held(*key),
))]
pub(crate) fn map_probe<'a, K: Ord, V>(map: &'a BTreeMap<K, V>, key: &K) -> Option<&'a V> {
    map.get(key)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        btree_map_insert_ensures(old(map), final(map), key, made, out),
        obeys_cmp::<K>() && obeys_cmp_concrete_eq::<K>() && btree_map_inv(old(map)) ==> {
            &&& btree_map_inv(final(map))
            &&& out == old(map).held(key)
            &&& final(map)@ == old(map)@.insert(key, made)
            &&& only(*old(map), *final(map), key, Some(made))
        },
))]
pub(crate) fn map_replace<K: Ord, V>(map: &mut BTreeMap<K, V>, key: K, made: V) -> Option<V> {
    map.insert(key, made)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        btree_set_contains_ensures(set, key, out),
        obeys_cmp::<S>() && obeys_cmp_concrete_eq::<S>() && btree_set_inv(set)
            ==> out == set@.contains(*key),
))]
pub(crate) fn set_probe<S: Ord>(set: &BTreeSet<S>, key: &S) -> bool {
    set.contains(key)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        btree_set_insert_ensures(old(set), final(set), key, out),
        obeys_cmp::<S>() && obeys_cmp_concrete_eq::<S>() && btree_set_inv(old(set)) ==> {
            &&& btree_set_inv(final(set))
            &&& out == !old(set)@.contains(key)
            &&& final(set)@ == old(set)@.insert(key)
            &&& forall|other: S| #[trigger] final(set)@.contains(other)
                == (old(set)@.contains(other) || other == key)
        },
))]
pub(crate) fn set_enter<S: Ord>(set: &mut BTreeSet<S>, key: S) -> bool {
    set.insert(key)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        btree_set_remove_ensures(old(set), final(set), key, out),
        obeys_cmp::<S>() && obeys_cmp_concrete_eq::<S>() && btree_set_inv(old(set)) ==> {
            &&& btree_set_inv(final(set))
            &&& out == old(set)@.contains(*key)
            &&& final(set)@ == old(set)@.remove(*key)
            &&& forall|other: S| #[trigger] final(set)@.contains(other)
                == (old(set)@.contains(other) && other != *key)
        },
))]
pub(crate) fn set_leave<S: Ord>(set: &mut BTreeSet<S>, key: &S) -> bool {
    set.remove(key)
}

/// Only the borrowed component needs a clone, whose contract need not promise equality.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        strictly_cloned::<T>(*key, out),
        cloned::<T>(*key, out),
))]
pub(crate) fn stored_key<T: Clone>(key: &T) -> T { T::clone(key) }

/// Lookup and insertion of a borrowed pair use the same prefix and clone the same suffix.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 == key.0,
        strictly_cloned::<T>(*key.1, out.1),
        cloned::<T>(*key.1, out.1),
))]
pub(crate) fn stored_pair<A: Copy, T: Clone>(key: (A, &T)) -> (A, T) {
    (key.0, stored_key(key.1))
}

#[cfg(verus_keep_ghost)]
verus! {
/// All entries before this position were visited and rejected.
pub open spec fn rejected<K, V, T: Fn(&K, &V) -> bool>(test: T, entries: Seq<(&K, &V)>, count: int) -> bool {
    forall|i: int| 0 <= i < count ==> call_ensures(test, #[trigger] entries[i], false)
}

/// A successful scan returns the entry at the first passing position, including its original borrows.
pub open spec fn picked<K, V, T: Fn(&K, &V) -> bool>(
    test: T, entries: Seq<(&K, &V)>, found: Option<(&K, &V)>,
) -> bool {
    match found {
        Some(entry) => exists|i: int| {
            &&& 0 <= i < entries.len()
            &&& #[trigger] rejected(test, entries, i)
            &&& entry == entries[i]
            &&& call_ensures(test, entry, true)
        },
        None => rejected(test, entries, entries.len() as int),
    }
}
}

/// Scan the borrowed entries once, stopping as soon as the predicate accepts one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        entries.obeys_prophetic_iter_laws(),
        entries.decrease() is Some,
        forall|key: &K, value: &V| #[trigger] call_requires(test, (key, value)),
    ensures picked(test, entries.remaining(), out),
))]
pub(crate) fn first_passing<'a, K: 'a, V: 'a, I: Iterator<Item = (&'a K, &'a V)>, T: Fn(&K, &V) -> bool>(
    entries: I, test: T,
) -> Option<(&'a K, &'a V)> {
    let mut rest = entries;
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = IteratorSpec::remaining(&rest);
        let ghost mut seen: int = 0;
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            all == entries.remaining(),
            0 <= seen <= all.len(),
            rejected(test, all, seen),
            IteratorSpec::remaining(&rest) == all.skip(seen),
            IteratorSpec::obeys_prophetic_iter_laws(&rest),
            IteratorSpec::decrease(&rest) is Some,
            forall|key: &K, value: &V| #[trigger] call_requires(test, (key, value)),
        decreases IteratorSpec::decrease(&rest)->Some_0,
    ))]
    loop {
        let Some(entry) = rest.next() else { return None };
        let passes = test(entry.0, entry.1);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(entry == all[seen]);
            assert(call_ensures(test, all[seen], passes));
        }
        if passes { return Some(entry); }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(rejected(test, all, seen + 1));
            assert(all.skip(seen).drop_first() =~= all.skip(seen + 1));
            seen = seen + 1;
        }
    }
}

/// A rejected interval has no result. Otherwise the scan uses the iterator supplied for exactly these cuts.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        cuts matches Some(range) ==> call_requires(open_range, (range,)),
        forall|range: C, entries: I| cuts == Some(range) && #[trigger] call_ensures(open_range, (range,), entries)
            ==> entries.obeys_prophetic_iter_laws() && entries.decrease() is Some,
        forall|key: &K, value: &V| #[trigger] call_requires(test, (key, value)),
    ensures match cuts {
        None => out is None,
        Some(range) => exists|entries: I| #[trigger] call_ensures(open_range, (range,), entries)
            && picked(test, entries.remaining(), out),
    },
))]
pub(crate) fn first_in_bounds<'a, K: 'a, V: 'a, C, I, R, T>(
    cuts: Option<C>, open_range: R, test: T,
) -> Option<(&'a K, &'a V)>
where
    I: Iterator<Item = (&'a K, &'a V)>,
    R: FnOnce(C) -> I,
    T: Fn(&K, &V) -> bool,
{
    let Some(range) = cuts else { return None };
    let entries = open_range(range);
    let found = first_passing(entries, test);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(call_ensures(open_range, (range,), entries));
        assert(picked(test, entries.remaining(), found));
    }
    found
}

/// A probe and an insertion each hand the library a key that is [`Lent`] for the caller's. This asks nothing of the clone.
#[cfg_attr(verus_keep_ghost, verus_verify)]
trait KeyOf<S>: Lent<S> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires forall|probe: &S| #[trigger] call_requires(f, (probe,)),
        ensures exists|name: S| <Self as Lent<S>>::lent(*self, name) && #[trigger] call_ensures(f, (&name,), out),
    ))]
    fn with_ref<R, F: FnOnce(&S) -> R>(&self, f: F) -> R;

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures <Self as Lent<S>>::lent(self, out)))]
    fn into_stored(self) -> S;
}

#[path = "keyed/conversion.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod conversion;

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
#[path = "keyed_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod keyed_step;

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use keyed_step::bounds;

/// Believed of `imbl` and of the standard library, whose code no proof here reads. For the maps of `imbl` it holds of this map
/// alone and not of the maps that share its nodes.
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::external)]
mod believed {
    use super::{Ascending, Asked, BTreeMap, BTreeSet, Edited, EmptyGroup, KeyOf, Members, Ordered, Rows, Tables, bounds, keyed_step};

    #[cfg(all(verus_keep_ghost, feature = "verus"))]
    vstd::prelude::verus! {
        #[verifier::external]
        impl<S, K, V> super::Shown<K, V> for imbl::OrdMap<S, V> {
            open spec fn held(&self, _key: K) -> Option<V> { None }
        }

        #[verifier::external]
        impl<S, T> super::Contained<T> for imbl::OrdSet<S> {
            open spec fn has(&self, _item: T) -> bool { false }
        }
    }

    impl<K: Ord, V> Tables<K, V> for BTreeMap<K, V> {
        fn get(&self, key: &K) -> Option<&V> { super::map_probe(self, key) }
    }

    impl<K: Ord + Ordered, V> Ascending<K, V> for BTreeMap<K, V> {
        fn first_where<'a, T: Fn(&K, &V) -> bool>(&'a self, after: Option<&K>, through: Option<&K>, test: T) -> Option<(&'a K, &'a V)> {
            super::first_in_bounds(bounds(after, through), |range| self.range::<K, _>(range), test)
        }
    }

    impl<S, K, V> Tables<K, V> for imbl::OrdMap<S, V>
    where S: Ord + Clone, K: KeyOf<S>, V: Clone {
        fn get(&self, key: &K) -> Option<&V> { key.with_ref(|k| imbl::OrdMap::get(self, k)) }
    }

    impl<S, K, V> Edited<K, V> for imbl::OrdMap<S, V>
    where S: Ord + Clone, K: KeyOf<S>, V: Clone {
        fn set(&mut self, key: K, made: V) { self.insert(key.into_stored(), made); }
    }

    impl<K: Ord + Clone, V: Clone> Rows<K, V> for imbl::OrdMap<K, V> {
        fn take(&mut self, key: &K) -> Option<V> { self.remove(key) }
    }

    impl<S, T> Asked<T> for BTreeSet<S>
    where S: Ord, T: KeyOf<S> {
        fn holds(&self, item: &T) -> bool { item.with_ref(|k| super::set_probe(self, k)) }
    }

    impl<S, T> Members<T> for BTreeSet<S>
    where S: Ord, T: KeyOf<S> {
        fn enter(&mut self, item: T) -> bool { super::set_enter(self, item.into_stored()) }
        fn leave(&mut self, item: &T) -> bool { item.with_ref(|k| super::set_leave(self, k)) }
    }

    impl<S, T> Members<T> for imbl::OrdSet<S>
    where S: Ord + Clone, T: KeyOf<S> {
        fn enter(&mut self, item: T) -> bool { keyed_step::is_new(self.insert(item.into_stored())) }
        fn leave(&mut self, item: &T) -> bool { keyed_step::was_present(item.with_ref(|k| self.remove(k))) }
    }

    impl<S, T> EmptyGroup<T> for imbl::OrdSet<S>
    where S: Ord + Clone, T: KeyOf<S> {
        fn none() -> Self { imbl::OrdSet::new() }
        fn is_none(&self) -> bool { self.is_empty() }
    }
}

/// Puts what `change` makes of the entry of `table` in its place.
/// No other entry changes. A refusal comes from the original entry and changes nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|held: Option<&V>| #[trigger] call_requires(change, (held,)),
    ensures
        forall|other: K| other != table ==> #[trigger] final(tables).held(other) == old(tables).held(other),
        out is Ok ==> final(tables).held(table) is Some,
        out is Ok ==> exists|made: V| #[trigger] makes(change, old(tables).held(table), made)
            && only(*old(tables), *final(tables), table, Some(made)),
        out is Err ==> *final(tables) == *old(tables),
        out matches Err(refused) ==> exists|given: Option<&V>| owned(given) == old(tables).held(table)
            && #[trigger] call_ensures(change, (given,), Err::<V, E>(refused)),
))]
pub fn change_one<K: Copy, V, E, M: Edited<K, V>, Change: FnOnce(Option<&V>) -> Result<V, E>>(
    tables: &mut M, table: K, change: Change,
) -> Result<(), E> {
    let held = tables.get(&table);
    let made = match change(held) {
        Ok(made) => made,
        Err(refused) => {
            let out: Result<(), E> = Err(refused);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(out matches Err(r) && owned(held) == tables.held(table)
                    && call_ensures(change, (held,), Err::<V, E>(r)));
            }
            return out;
        }
    };
    #[cfg(verus_keep_ghost)]
    proof! { assert(makes(change, tables.held(table), made)); }
    tables.set(table, made);
    Ok(())
}

/// Puts what `change` makes of the entry of `key` in its place, or leaves the key without one. No other entry changes.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires call_requires(change, (old(map).held(key),)),
    ensures
        call_ensures(change, (old(map).held(key),), final(map).held(key)),
        only(*old(map), *final(map), key, final(map).held(key)),
        forall|other: K| other != key ==> #[trigger] final(map).held(other) == old(map).held(other),
))]
pub fn alter<K, V, M: Rows<K, V>, Change: FnOnce(Option<V>) -> Option<V>>(map: &mut M, key: K, change: Change) {
    let held = map.take(&key);
    if let Some(made) = change(held) { map.set(key, made); }
}

#[cfg_attr(not(test), expect(dead_code, reason = "All builds compile the same oracle, but only the collection tests call it."))]
#[path = "keyed/oracle.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod oracle;

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    fn agrees_table<M: Tables<u32, u32>>(map: &M, plain: &[(u32, u32)]) {
        for key in 0..24 {
            let (actual, expected) = oracle::lookup_pair(map, plain, key);
            assert_eq!(actual, expected, "{key}");
        }
    }

    fn agrees_ascending<M: Ascending<u32, u32>>(map: &M, plain: &[(u32, u32)]) {
        agrees_table(map, plain);
        let edges: Vec<_> = std::iter::once(None).chain([0, 1, 7, 12, 23, 40].map(Some)).collect();
        for &after in &edges {
            for &through in &edges {
                for odd in [false, true] {
                    let found = oracle::copy_hit(map.first_where(
                        after.as_ref(), through.as_ref(), |_, value| oracle::accepts_value(*value, odd),
                    ));
                    let expected = oracle::first(plain, after, through, odd);
                    assert!(oracle::agrees_range(found, expected, after, through, odd),
                        "{after:?} {through:?} {odd} found={found:?} expected={expected:?}");
                }
            }
        }
    }

    #[test]
    fn list_lookup_keeps_the_first_hit_and_range_search_takes_the_least_pair() {
        let mut plain = vec![(7, 9), (3, 8), (7, 5), (1, 3)];
        assert_eq!(oracle::get(&plain, 7), Some(9));
        assert!(!oracle::agrees_range(Some((7, 9)), Some((7, 5)), Some(1), Some(7), true));
        assert!(!oracle::agrees_range(None, Some((7, 5)), Some(1), Some(7), true));
        assert_eq!(oracle::first(&plain, Some(1), Some(7), false), Some((3, 8)));
        assert_eq!(oracle::first(&plain, Some(1), Some(7), true), Some((7, 5)));
        let original = plain.clone();
        oracle::record_insert(&mut plain, 7, Some(9), 4);
        assert_eq!(plain, original);
        assert!(!oracle::valid_hit(Some((3, 8)), Some(1), Some(7), true));
        assert!(!oracle::valid_hit(Some((1, 3)), Some(1), Some(7), false));
        let replaced = oracle::put(&plain, 7, Some(4));
        assert_eq!(replaced, [(3, 8), (1, 3), (7, 4)]);
        plain = oracle::put(&plain, 7, None);
        assert_eq!(oracle::get(&plain, 7), None);
        assert_eq!(oracle::first(&plain, Some(1), Some(7), true), None);
        assert_eq!(oracle::first(&plain, None, None, true), Some((1, 3)));
    }

    #[test]
    fn rejected_cuts_never_open_the_range_and_a_hit_stops_the_scan() {
        let map = BTreeMap::from([(1, 10), (2, 20), (3, 30), (4, 40)]);
        for lo in 0..=4 {
            for hi in 0..=4 {
                let mut opened = 0;
                let visits = std::cell::RefCell::new(Vec::new());
                let got = first_in_bounds(
                    bounds(Some(&lo), Some(&hi)),
                    |range| { opened += 1; map.range::<i32, _>(range) },
                    |key, value| {
                        visits.borrow_mut().push(*key);
                        oracle::meets_threshold(value, 30)
                    },
                );
                let expected = oracle::threshold_hit(lo, hi);
                assert_eq!(got.map(|(&k, &v)| (k, v)), expected, "{lo} {hi}");
                assert_eq!(opened, oracle::range_opens(lo, hi), "{lo} {hi}");
                let visits = visits.into_inner();
                assert_eq!(visits.len(), oracle::visit_count(lo, hi), "{lo} {hi}");
                assert!(oracle::consecutive_visits(lo, &visits), "{lo} {hi} {visits:?}");
            }
        }
        let visits = std::cell::RefCell::new(Vec::new());
        let hit = map.first_where(Some(&1), Some(&4), |key, value| {
            visits.borrow_mut().push(*key);
            oracle::meets_threshold(value, 30)
        });
        assert_eq!(hit, Some((&3, &30)));
        assert_eq!(visits.into_inner(), [2, 3]);
    }

    #[test]
    fn a_shared_map_is_a_map() {
        let (mut map, mut plain) = (imbl::OrdMap::<u32, u32>::default(), Vec::new());
        let mut before = Vec::new();
        agrees_table(&map, &plain);
        for step in 0..168_u32 {
            let (key, snapshot) = oracle::map_step(step);
            if snapshot { before.push((map.clone(), plain.clone())); }
            let prior = plain.clone();
            let held = oracle::get(&prior, key);
            match oracle::edit(step) {
                oracle::Edit::Replace => {
                    assert_eq!(oracle::write_and_read(&mut map, key, step), Some(step));
                    plain = oracle::put(&plain, key, Some(step));
                }
                oracle::Edit::Insert => {
                    let result = change_one(&mut map, key, |previous| oracle::try_insert(previous, step));
                    assert!(oracle::agrees_insert(held, result, oracle::read_value(&map, key), step), "{step}");
                    oracle::record_insert(&mut plain, key, held, step);
                }
                oracle::Edit::Increment => {
                    alter(&mut map, key, oracle::bump);
                    plain = oracle::put(&plain, key, Some(oracle::increment(held).unwrap()));
                }
                oracle::Edit::KeepEven => {
                    alter(&mut map, key, oracle::discard_odd);
                    plain = oracle::put(&plain, key, oracle::keep_even(held));
                }
                oracle::Edit::Remove => {
                    assert!(oracle::agrees_take(held, oracle::take_and_read(&mut map, key)), "{step}");
                    plain = oracle::put(&plain, key, None);
                }
            }
            let written = oracle::get(&plain, key);
            assert_eq!(written, oracle::edited_value(oracle::edit(step), held, step));
            assert!(oracle::map_size(prior.len(), map.len(), plain.len(), held, written));
            for probe in 0..24 {
                let model = oracle::get(&plain, probe);
                let actual = oracle::read_value(&map, probe);
                assert!(oracle::agrees_at_key(probe, key, oracle::get(&prior, probe), written, model, actual),
                    "{probe} model={model:?} actual={actual:?}");
            }
        }
        oracle::write_pair(&mut map, (3, 10), (8, 20));
        let both = map.clone();
        alter(&mut map, 3, |held| oracle::discard_value(held, 10));
        assert_eq!(oracle::read_pair(&map, 3, 8), (None, Some(20)));
        assert_eq!(oracle::read_pair(&both, 3, 8), (Some(10), Some(20)));
        alter(&mut map, 3, |held| oracle::fill_missing(held, 11));
        assert_eq!(oracle::read_pair(&map, 3, 8), (Some(11), Some(20)));
        alter(&mut map, 8, oracle::bump_present);
        alter(&mut map, 8, |held| oracle::discard_value(held, 21));
        assert_eq!(oracle::read_pair(&map, 3, 8), (Some(11), None));
        assert_eq!(oracle::read_pair(&both, 3, 8), (Some(10), Some(20)));
        oracle::write_pair(&mut map, (3, 12), (3, 13));
        assert_eq!(oracle::read_pair(&map, 3, 8), (Some(13), None));
        for (map, plain) in &before { agrees_table(map, plain); }
    }

    #[test]
    fn a_timestamp_search_excludes_the_previous_cut_and_includes_the_last_instant() {
        let times = BTreeMap::from([(i64::MIN, 1), (0, 2), (i64::MAX, 3)]);
        let first = |after: Option<i64>, through: i64| {
            let time = oracle::hit_time(times.first_where(after.as_ref(), Some(&through), |_, _| true));
            assert!(oracle::valid_time(time, after, through));
            time
        };
        assert!(!oracle::valid_time(Some(i64::MIN), Some(i64::MIN), i64::MAX));
        assert!(!oracle::valid_time(Some(i64::MAX), None, 0));
        for after in [None, Some(i64::MIN), Some(-1), Some(0), Some(1), Some(i64::MAX)] {
            for through in [i64::MIN, -1, 0, 1, i64::MAX] {
                assert_eq!(first(after, through), oracle::first_time(after, through), "{after:?} {through}");
            }
        }
        assert_eq!(first(None, i64::MIN), Some(i64::MIN));
        assert_eq!(first(Some(i64::MIN), 0), Some(0));
        assert_eq!(first(Some(0), i64::MAX), Some(i64::MAX));
        assert_eq!(first(Some(i64::MAX), i64::MAX), None);
        assert_eq!(first(Some(0), i64::MIN), None);
    }

    #[test]
    fn a_standard_map_is_a_map() {
        let (mut map, mut plain) = (BTreeMap::<u32, u32>::default(), Vec::new());
        let mut before = Vec::new();
        agrees_ascending(&map, &plain);
        for step in 0..96_u32 {
            let (key, snapshot) = oracle::map_step(step);
            if snapshot { before.push((map.clone(), plain.clone())); }
            let displaced = map_replace(&mut map, key, step);
            let current = oracle::read_value(&map, key);
            assert!(oracle::agrees_replace(oracle::get(&plain, key), displaced, current, step), "{step}");
            plain = oracle::put(&plain, key, Some(step));
            agrees_ascending(&map, &plain);
        }
        for (map, plain) in &before { agrees_ascending(map, plain); }
    }

    #[test]
    fn a_borrowed_key_is_the_key() {
        let mut map = imbl::OrdMap::<String, u32>::new();
        let (one, other) = (String::from("one"), String::from("other"));
        change_one(&mut map, &one, |held| oracle::insert_one(held, ())).unwrap();
        let before = oracle::borrowed_pair(&map, &&one, &&other);
        assert_eq!(change_one(&mut map, &one, |held| oracle::insert_one(held, "taken")), Err("taken"));
        assert!(oracle::preserves_selected(before, oracle::borrowed_pair(&map, &&one, &&other), 1));
    }

    fn a_set_is_a_list<S: Members<u32> + Default + Clone>(holds: impl Fn(&S, u32) -> bool) {
        let (mut set, mut plain) = (S::default(), Vec::<u32>::new());
        assert!(set.enter(11));
        plain.push(11);
        let mut before = Vec::new();
        for step in 0..60_u32 {
            let (item, removing, snapshot) = oracle::set_step(step);
            if snapshot { before.push((set.clone(), plain.clone())); }
            let prior = plain.clone();
            let there = oracle::contains(&prior, item);
            let changed = oracle::apply_membership(&mut set, item, removing);
            assert!(oracle::agrees_membership(there, removing, changed, holds(&set, item)), "{step}");
            oracle::update_set(&mut plain, item, removing);
            assert!(oracle::kept_sentinel(&plain, 11, holds(&set, 11)), "{step}");
            assert!(oracle::set_size(prior.len(), plain.len(), there, removing));
            for probe in 0..=11 {
                let model = oracle::contains(&plain, probe);
                let actual = holds(&set, probe);
                assert!(oracle::agrees_at_item(probe, item, oracle::contains(&prior, probe), removing, model, actual),
                    "{probe} model={model} actual={actual}");
            }
        }
        for (set, plain) in before {
            for item in 0..=11 { assert!(oracle::agrees_snapshot(&plain, item, holds(&set, item)), "{item}"); }
        }
    }

    /// The sets that take a borrowed item, alone or behind a number, hold what the plain list holds.
    fn a_borrowed_item_is_the_item<S, Pairs>(holds: impl Fn(&S, &String) -> bool, pair_holds: impl Fn(&Pairs, u8, &String) -> bool)
    where
        S: for<'t> Members<&'t String> + Default,
        Pairs: for<'t> Members<(u8, &'t String)> + Default,
    {
        let (mut set, mut pairs) = (S::default(), Pairs::default());
        let (one, other) = (String::from("one"), String::from("other"));
        assert_eq!(oracle::enter_twice(&mut set, &one), (true, false));
        assert!(oracle::only_selected(holds(&set, &one), holds(&set, &other)));
        assert!(!set.leave(&&other));
        assert_eq!(oracle::leave_twice(&mut set, &&one), (true, false));
        assert!(!holds(&set, &one));
        assert_eq!(oracle::enter_twice(&mut pairs, (1, &one)), (true, false));
        assert_eq!(oracle::enter_pair(&mut pairs, (1, &one), (2, &one)), (false, true));
        assert_eq!(oracle::leave_then_enter(&mut pairs, (1, &other)), (false, true));
        let equal = one.clone();
        assert_eq!(oracle::enter_then_leave(&mut pairs, (1, &equal)), (false, true));
        assert!(oracle::isolated_removal(
            pair_holds(&pairs, 1, &one), pair_holds(&pairs, 2, &one), pair_holds(&pairs, 1, &other),
        ));
        assert_eq!(oracle::leave_pair(&mut pairs, &(2, &equal), &(2, &one)), (true, false));
        assert!(oracle::only_selected(pair_holds(&pairs, 1, &other), pair_holds(&pairs, 2, &other)));
        assert_eq!(oracle::enter_pair(&mut pairs, (2, &other), (2, &other)), (true, false));
        assert_eq!(oracle::leave_pair(&mut pairs, &(1, &other), &(2, &other)), (true, true));
    }

    #[test]
    fn a_borrowed_item_is_the_item_in_both_sets() {
        a_borrowed_item_is_the_item::<imbl::OrdSet<String>, imbl::OrdSet<(u8, String)>>(
            |set, item| set.contains(item), |pairs, number, item| pairs.contains(&(number, item.clone())),
        );
        a_borrowed_item_is_the_item::<BTreeSet<String>, BTreeSet<(u8, String)>>(
            |set, item| Asked::holds(set, &item), |pairs, number, item| Asked::holds(pairs, &(number, item)),
        );
        let (mut group, empty) = oracle::new_group::<&String, imbl::OrdSet<String>>();
        assert!(empty);
        group.insert(String::from("one"));
        assert!(!EmptyGroup::<&String>::is_none(&group));
        let one = String::from("one");
        let (mut plain, empty) = oracle::new_group::<&String, BTreeSet<String>>();
        assert!(empty);
        assert_eq!(oracle::enter_and_check_empty(&mut plain, &one), (true, false));
        assert_eq!(oracle::leave_and_check_empty(&mut plain, &&one), (true, true));
        let (mut borrowed, empty) = oracle::new_group::<&String, BTreeSet<&String>>();
        assert!(empty);
        assert_eq!(oracle::enter_and_check_empty(&mut borrowed, &one), (true, false));
        assert_eq!(oracle::leave_and_check_empty(&mut borrowed, &&one), (true, true));
        let (mut pairs, empty) = oracle::new_group::<(u32, &String), BTreeSet<(u32, String)>>();
        assert!(empty);
        assert_eq!(oracle::enter_and_check_empty(&mut pairs, (7, &one)), (true, false));
        assert_eq!(oracle::leave_and_check_empty(&mut pairs, &(7, &one)), (true, true));
    }

    #[test]
    fn a_shared_set_is_a_set() { a_set_is_a_list::<imbl::OrdSet<u32>>(|set, item| set.contains(&item)); }

    #[test]
    fn a_standard_set_is_a_set() { a_set_is_a_list::<BTreeSet<u32>>(|set, item| Asked::holds(set, &item)); }
}
