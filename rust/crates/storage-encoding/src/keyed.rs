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
    /// A tree map shows values under its own key type.
    /// ```compile_fail,E0277
    /// use rtdb_storage_encoding::keyed::Shown;
    /// fn table<M: Shown<u32, bool>>() {}
    /// table::<std::collections::BTreeMap<u64, bool>>();
    /// ```
    pub trait Shown<K, V> {}
    impl<K: Ord, V> Shown<K, V> for super::BTreeMap<K, V> {}
    impl<S, K, V> Shown<K, V> for imbl::OrdMap<S, V> {}

    /// A tree set accepts only names for its stored item.
    /// ```compile_fail,E0277
    /// use rtdb_storage_encoding::keyed::Contained;
    /// fn group<G: Contained<u32>>() {}
    /// group::<std::collections::BTreeSet<u64>>();
    /// ```
    pub trait Contained<T> {}
    impl<S: Ord, T: Stored<S>> Contained<T> for super::BTreeSet<S> {}
    impl<S, T> Contained<T> for imbl::OrdSet<S> {}

    /// Each component of a range key needs a modeled order.
    /// ```compile_fail,E0277
    /// use rtdb_storage_encoding::keyed::Ordered;
    /// fn range<K: Ordered>() {}
    /// range::<(rtdb_storage_encoding::id::Iid, String)>();
    /// ```
    pub trait Ordered {}
    impl Ordered for rtdb_value::timestamp::Timestamp {}
    impl Ordered for crate::id::Iid {}
    impl<A: Ordered, B: Ordered> Ordered for (A, B) {}

    // Keep the erased marker closed over exactly the forms that prove coverage and injectivity.
    pub trait StoredForm<S> {}
    impl<T> StoredForm<T> for T {}
    impl<T> StoredForm<T> for &T {}
    impl<A, T> StoredForm<(A, T)> for (A, &T) {}
    /// The proof takes each name by value, so erasure must still rule out trait objects.
    /// ```compile_fail,E0038
    /// use rtdb_storage_encoding::keyed::Stored;
    /// let _: &dyn Stored<u32> = &1u32;
    /// ```
    pub trait Stored<S>: Sized + StoredForm<S> {}
    impl<S, T: StoredForm<S>> Stored<S> for T {}

    pub trait LentForm<S>: Stored<S> {}
    impl<T> LentForm<T> for T {}
    impl<T: Clone> LentForm<T> for &T {}
    impl<A, T: Clone> LentForm<(A, T)> for (A, &T) {}

    /// Borrowing a name for insertion requires a clone of its borrowed component.
    /// ```compile_fail,E0277
    /// use rtdb_storage_encoding::keyed::Lent;
    /// struct Key;
    /// fn insert<T: Lent<Key>>() {}
    /// insert::<&Key>();
    /// ```
    /// A caller cannot bypass the clone requirement by implementing the marker for its own key.
    /// ```compile_fail
    /// use rtdb_storage_encoding::keyed::Lent;
    /// struct Key;
    /// impl Lent<Key> for &Key {}
    /// ```
    pub trait Lent<S>: Stored<S> + LentForm<S> {}
    impl<S, T: LentForm<S>> Lent<S> for T {}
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

    /// A clone used for a library call preserves the caller's stored key.
    pub open spec fn faithful_name<S, T: Lent<S>>(item: T) -> bool {
        forall|name: S| #[trigger] <T as Lent<S>>::lent(item, name) ==> name == <T as Stored<S>>::stored(item)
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

    /// Read one member after an edit, including probes of unrelated members.
    // lean-link: keyed_edits = RTDB.Core.KeyedEdits.member
    pub open spec fn edited_member(same: bool, prior: bool, removing: bool) -> bool {
        (same && !removing) || (!same && prior)
    }

    /// A reported change witnesses the transition at the edited member.
    // lean-link: keyed_edits = RTDB.Core.KeyedEdits.transition
    pub open spec fn membership_transition(prior: bool, removing: bool, changed: bool, current: bool) -> bool {
        current == !removing && changed == (prior != current)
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
            == defined_entry(key, other, old(self).held(other), Some(made)),
        forall|other: K| (#[trigger] final(self).held(other) != old(self).held(other))
            == (other == key && old(self).held(key) != Some(made)),
    ))]
    fn set(&mut self, key: K, made: V);
}

/// Entries that can go.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub trait Rows<K, V>: Edited<K, V> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == old(self).held(*key),
        forall|other: K| #[trigger] final(self).held(other)
            == defined_entry(*key, other, old(self).held(other), None),
        forall|other: K| (#[trigger] final(self).held(other) != old(self).held(other))
            == (other == *key && out is Some),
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

#[cfg_attr(not(test), expect(dead_code, reason = "Only the ordered collection tests use unfiltered scans."))]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out))]
fn accept_entry<K, V>(_key: &K, _value: &V) -> bool { true }

/// An unfiltered scan witnesses the least entry in the window, or that the window is empty.
#[cfg_attr(not(test), expect(dead_code, reason = "Only the ordered collection tests use unfiltered scans."))]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some((key, value)) => {
            &&& map.held(*key) == Some(*value)
            &&& between(after, through, *key)
            &&& forall|other: K| #[trigger] map.held(other) is Some && between(after, through, other)
                ==> !other.below(key)
        },
        None => forall|other: K| #[trigger] map.held(other) is Some ==> !between(after, through, other),
    },
))]
fn first_in_window<'a, K: Ordered, V, M: Ascending<K, V>>(
    map: &'a M, after: Option<&K>, through: Option<&K>,
) -> Option<(&'a K, &'a V)> {
    map.first_where(after, through, accept_entry::<K, V>)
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
        membership_transition(old(self).has(item), false, out, final(self).has(item)),
        forall|other: T| #[trigger] final(self).has(other) == edited_member(other == item, old(self).has(other), false),
        forall|other: T| (#[trigger] final(self).has(other) != old(self).has(other))
            == (other == item && out),
    ))]
    fn enter(&mut self, item: T) -> bool;

    /// Takes `item` out, and answers whether it was there.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == old(self).has(*item),
        membership_transition(old(self).has(*item), true, out, final(self).has(*item)),
        forall|other: T| #[trigger] final(self).has(other) == edited_member(other == *item, old(self).has(other), true),
        forall|other: T| (#[trigger] final(self).has(other) != old(self).has(other))
            == (other == *item && out),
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

// Both erase scans mount the concrete key types and use the same order as the crate.
#[cfg(all(verus_keep_ghost, any(feature = "verus", erase_key_order)))]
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
            &&& membership_transition(old(set)@.contains(key), false, out, final(set)@.contains(key))
            &&& forall|other: S| #[trigger] final(set)@.contains(other)
                == edited_member(other == key, old(set)@.contains(other), false)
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
            &&& membership_transition(old(set)@.contains(*key), true, out, final(set)@.contains(*key))
            &&& forall|other: S| #[trigger] final(set)@.contains(other)
                == edited_member(other == *key, old(set)@.contains(other), true)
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
/// The library enumerates exactly the map entries in the window, in key order.
pub open spec fn ordered_window<K: Ord + Ordered, V>(
    map: &BTreeMap<K, V>, after: Option<&K>, through: Option<&K>, rows: Seq<(&K, &V)>,
) -> bool {
    &&& forall|i: int| 0 <= i < rows.len() ==> {
        &&& map.held(*(#[trigger] rows[i]).0) == Some(*rows[i].1)
        &&& between(after, through, *rows[i].0)
    }
    &&& forall|key: K| #[trigger] map.held(key) is Some && between(after, through, key)
        ==> exists|i: int| 0 <= i < rows.len() && #[trigger] rows[i] == (&key, &map.held(key)->Some_0)
    &&& forall|i: int, j: int| 0 <= i < rows.len() && 0 <= j < rows.len()
        && (#[trigger] rows[i]).0.below((#[trigger] rows[j]).0) ==> i < j
}

/// The result promised by Ascending::first_where for this window.
pub open spec fn window_result<K: Ord + Ordered, V, T: Fn(&K, &V) -> bool>(
    map: &BTreeMap<K, V>, after: Option<&K>, through: Option<&K>, test: T, found: Option<(&K, &V)>,
) -> bool {
    match found {
        Some((key, value)) => {
            &&& map.held(*key) == Some(*value) && between(after, through, *key)
            &&& call_ensures(test, (key, value), true)
            &&& forall|other: K| #[trigger] map.held(other) is Some && between(after, through, other)
                && other.below(key) ==> call_ensures(test, (&other, &map.held(other)->Some_0), false)
        },
        None => forall|other: K| #[trigger] map.held(other) is Some && between(after, through, other)
            ==> call_ensures(test, (&other, &map.held(other)->Some_0), false),
    }
}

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
        None => {
            &&& out is None
            &&& forall|map: &BTreeMap<K, V>, after: Option<&K>, through: Option<&K>|
                #[trigger] ordered_window(map, after, through, Seq::empty())
                    ==> window_result(map, after, through, test, out)
        },
        Some(range) => exists|entries: I| #[trigger] call_ensures(open_range, (range,), entries)
            && picked(test, entries.remaining(), out)
            && (forall|map: &BTreeMap<K, V>, after: Option<&K>, through: Option<&K>|
                #[trigger] ordered_window(map, after, through, entries.remaining())
                    ==> window_result(map, after, through, test, out)),
    },
))]
pub(crate) fn first_in_bounds<'a, K: Ord + Ordered + 'a, V: 'a, C, I, R, T>(
    cuts: Option<C>, open_range: R, test: T,
) -> Option<(&'a K, &'a V)>
where
    I: Iterator<Item = (&'a K, &'a V)>,
    R: FnOnce(C) -> I,
    T: Fn(&K, &V) -> bool,
{
    let Some(range) = cuts else {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|map: &BTreeMap<K, V>, after: Option<&K>, through: Option<&K>|
                #[trigger] ordered_window(map, after, through, Seq::empty())
                    implies window_result(map, after, through, test, None) by {
                assert forall|other: K| #[trigger] map.held(other) is Some
                    implies !between(after, through, other) by {
                    assert(Seq::<(&K, &V)>::empty().len() == 0);
                }
            }
        }
        return None;
    };
    let entries = open_range(range);
    let found = first_passing(entries, test);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(call_ensures(open_range, (range,), entries));
        let rows = entries.remaining();
        let stop = match found {
            Some(entry) => choose|i: int| 0 <= i < rows.len() && #[trigger] rejected(test, rows, i)
                && entry == rows[i] && call_ensures(test, entry, true),
            None => rows.len() as int,
        };
        assert(rejected(test, rows, stop));
        assert forall|map: &BTreeMap<K, V>, after: Option<&K>, through: Option<&K>|
            #[trigger] ordered_window(map, after, through, rows)
                implies window_result(map, after, through, test, found) by {
            if let Some(entry) = found {
                assert(rows[stop] == entry);
                assert(map.held(*entry.0) == Some(*entry.1));
                assert(between(after, through, *entry.0));
            }
            assert forall|other: K| #[trigger] map.held(other) is Some && between(after, through, other)
                && (found matches Some(entry) ==> other.below(entry.0))
                implies call_ensures(test, (&other, &map.held(other)->Some_0), false) by {
                let i = choose|i: int| 0 <= i < rows.len() && #[trigger] rows[i] == (&other, &map.held(other)->Some_0);
                assert(i < stop);
                assert(call_ensures(test, rows[i], false));
            }
        }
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

/// Both membership and removal report the library's bit for the borrowed name.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|name: &S| #[trigger] call_requires(operation, (name,)),
    ensures
        exists|name: S| <T as Lent<S>>::lent(*item, name) && #[trigger] call_ensures(operation, (&name,), out),
        faithful_name::<S, T>(*item) ==> call_ensures(operation, (&<T as Stored<S>>::stored(*item),), out),
))]
fn probe_named<S, T: KeyOf<S>, F: FnOnce(&S) -> bool>(item: &T, operation: F) -> bool {
    item.with_ref(operation)
}

/// Membership always follows the actual probe on a lawful tree.
/// A faithful loan lets the caller read membership under its original item.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        btree_set_contains_ensures(set, name, out),
        obeys_cmp::<S>() && obeys_cmp_concrete_eq::<S>() && btree_set_inv(set)
            ==> out == set@.contains(*name),
        <T as Lent<S>>::lent(*_item, *name) && faithful_name::<S, T>(*_item)
            && obeys_cmp::<S>() && obeys_cmp_concrete_eq::<S>() && btree_set_inv(set)
            ==> out == set.has(*_item),
))]
fn holds_named<S: Ord, T: KeyOf<S>>(set: &BTreeSet<S>, _item: &T, name: &S) -> bool {
    set_probe(set, name)
}

/// Removing a faithful loan preserves every other caller-visible member, even on a miss.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        btree_set_remove_ensures(old(set), final(set), name, out),
        obeys_cmp::<S>() && obeys_cmp_concrete_eq::<S>() && btree_set_inv(old(set)) ==> {
            &&& btree_set_inv(final(set))
            &&& out == old(set)@.contains(*name)
            &&& final(set)@ == old(set)@.remove(*name)
            &&& (if out { final(set)@.insert(*name) } else { final(set)@ }) == old(set)@
            &&& forall|other: T| #[trigger] final(set).has(other)
                == edited_member(<T as Stored<S>>::stored(other) == *name, old(set).has(other), true)
        },
        <T as Lent<S>>::lent(*_item, *name) && faithful_name::<S, T>(*_item)
            && obeys_cmp::<S>() && obeys_cmp_concrete_eq::<S>() && btree_set_inv(old(set)) ==> {
            &&& btree_set_inv(final(set))
            &&& out == old(set).has(*_item)
            &&& (if out { final(set)@.insert(<T as Stored<S>>::stored(*_item)) } else { final(set)@ }) == old(set)@
            &&& membership_transition(old(set).has(*_item), true, out, final(set).has(*_item))
            &&& forall|other: T| (#[trigger] final(set).has(other) != old(set).has(other)) == (other == *_item && out)
            &&& forall|other: T| #[trigger] final(set).has(other) == edited_member(other == *_item, old(set).has(other), true)
        },
))]
fn leave_named<S: Ord, T: KeyOf<S>>(set: &mut BTreeSet<S>, _item: &T, name: &S) -> bool {
    let removed = set_leave(set, name);
    #[cfg(verus_keep_ghost)]
    proof! {
        if obeys_cmp::<S>() && obeys_cmp_concrete_eq::<S>() && btree_set_inv(old(set)) {
            if removed {
                assert(set@.insert(*name) =~= old(set)@);
            } else {
                assert(set@ =~= old(set)@);
            }
        }
        if <T as Lent<S>>::lent(*_item, *name) && faithful_name::<S, T>(*_item)
            && obeys_cmp::<S>() && obeys_cmp_concrete_eq::<S>() && btree_set_inv(old(set)) {
            assert(*name == <T as Stored<S>>::stored(*_item));
            assert forall|other: T| #[trigger] set.has(other) == edited_member(other == *_item, old(set).has(other), true) by {
                <T as Stored<S>>::same_name(*_item, other);
            }
        }
    }
    removed
}

/// Lookup and removal both return the entry at the borrowed name, including absence.
/// The point edit and its inverse use that same name even if a clone changed the key.
/// For removal, a point edit at a faithful stored name clears exactly the caller's key.
/// Reinstalling the returned entry restores every probe if the library returned the old entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|name: &S| #[trigger] call_requires(lookup, (name,)),
    ensures
        exists|name: S| <K as Lent<S>>::lent(*key, name)
            && #[trigger] call_ensures(lookup, (&name,), out)
            && (forall|probe: S, prior: Option<V>| (probe == name ==> prior == out) ==> {
                let after = #[trigger] defined_entry(name, probe, prior, None::<V>);
                &&& (after != prior) == (probe == name && out is Some)
                &&& defined_entry(name, probe, after, out) == prior
            })
            && (faithful_name::<S, K>(*key) ==> forall|other: K, prior: Option<V>|
                (*key == other ==> prior == out) ==> {
                    let edited = #[trigger] defined_entry(name, <K as Stored<S>>::stored(other), prior, None::<V>);
                    &&& (edited != prior) == (other == *key && out is Some)
                    &&& defined_entry(*key, other, edited, out) == prior
                })
            && (faithful_name::<S, K>(*key) ==> forall|other: K, prior: Option<V>|
                #[trigger] defined_entry(name, <K as Stored<S>>::stored(other), prior, None::<V>)
                    == defined_entry(*key, other, prior, None::<V>)),
        faithful_name::<S, K>(*key) ==> call_ensures(lookup, (&<K as Stored<S>>::stored(*key),), out),
))]
fn lookup_named<S, K: KeyOf<S>, V, F: FnOnce(&S) -> Option<V>>(key: &K, lookup: F) -> Option<V> {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|other: K| (<K as Stored<S>>::stored(*key) == #[trigger] <K as Stored<S>>::stored(other))
            == (*key == other) by {
            <K as Stored<S>>::same_name(*key, other);
        }
    }
    key.with_ref(lookup)
}

/// Pass the payload unchanged under a name lent by the key and return the library's prior value.
/// Undo at that name restores every stored probe without requiring a faithful clone.
/// A point edit at a faithful stored name replaces exactly the caller's entry.
/// Reinstalling the displaced entry also undoes a first insertion when that entry was absent.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|name: S| #[trigger] call_requires(insert, (name, made)),
    ensures
        exists|name: S| <K as Lent<S>>::lent(key, name)
            && #[trigger] call_ensures(insert, (name, made), out)
            && (forall|probe: S, prior: Option<V>| (probe == name ==> prior == out) ==> {
                let after = #[trigger] defined_entry(name, probe, prior, Some(made));
                &&& (after != prior) == (probe == name && out != Some(made))
                &&& defined_entry(name, probe, after, out) == prior
            })
            && (faithful_name::<S, K>(key) ==> forall|other: K, prior: Option<V>|
                (key == other ==> prior == out) ==> {
                    let edited = #[trigger] defined_entry(name, <K as Stored<S>>::stored(other), prior, Some(made));
                    &&& (edited != prior) == (other == key && out != Some(made))
                    &&& defined_entry(key, other, edited, out) == prior
                })
            && (faithful_name::<S, K>(key) ==> forall|other: K, prior: Option<V>|
                #[trigger] defined_entry(name, <K as Stored<S>>::stored(other), prior, Some(made))
                    == defined_entry(key, other, prior, Some(made))),
        faithful_name::<S, K>(key) ==> call_ensures(insert, (<K as Stored<S>>::stored(key), made), out),
))]
fn replace_named<S, K: KeyOf<S>, V, F: FnOnce(S, V) -> Option<V>>(key: K, made: V, insert: F) -> Option<V> {
    let name = key.into_stored();
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|other: K| (<K as Stored<S>>::stored(key) == #[trigger] <K as Stored<S>>::stored(other))
            == (key == other) by {
            <K as Stored<S>>::same_name(key, other);
        }
    }
    insert(name, made)
}

/// The inserted name may contain a clone. A faithful clone makes this the caller's own membership edit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures exists|name: S| #[trigger] <T as Lent<S>>::lent(item, name)
        && btree_set_insert_ensures(old(set), final(set), name, out)
        && (obeys_cmp::<S>() && obeys_cmp_concrete_eq::<S>() && btree_set_inv(old(set)) ==> {
            &&& btree_set_inv(final(set))
            &&& out == !old(set)@.contains(name)
            &&& final(set)@ == old(set)@.insert(name)
            &&& (if out { final(set)@.remove(name) } else { final(set)@ }) == old(set)@
            &&& forall|other: T| #[trigger] final(set).has(other)
                == edited_member(<T as Stored<S>>::stored(other) == name, old(set).has(other), false)
        }),
        faithful_name::<S, T>(item) && obeys_cmp::<S>() && obeys_cmp_concrete_eq::<S>() && btree_set_inv(old(set)) ==> {
            &&& out == !old(set).has(item)
            &&& (if out { final(set)@.remove(<T as Stored<S>>::stored(item)) } else { final(set)@ }) == old(set)@
            &&& membership_transition(old(set).has(item), false, out, final(set).has(item))
            &&& forall|other: T| (#[trigger] final(set).has(other) != old(set).has(other)) == (other == item && out)
            &&& forall|other: T| #[trigger] final(set).has(other) == edited_member(other == item, old(set).has(other), false)
        },
))]
fn enter_named<S: Ord, T: KeyOf<S>>(set: &mut BTreeSet<S>, item: T) -> bool {
    let name = item.into_stored();
    let fresh = set_enter(set, name);
    #[cfg(verus_keep_ghost)]
    proof! {
        if obeys_cmp::<S>() && obeys_cmp_concrete_eq::<S>() && btree_set_inv(old(set)) {
            if fresh {
                assert(set@.remove(name) =~= old(set)@);
            } else {
                assert(set@ =~= old(set)@);
            }
        }
        if faithful_name::<S, T>(item) && obeys_cmp::<S>() && obeys_cmp_concrete_eq::<S>() && btree_set_inv(old(set)) {
            assert(name == <T as Stored<S>>::stored(item));
            assert forall|other: T| #[trigger] set.has(other) == edited_member(other == item, old(set).has(other), false) by {
                <T as Stored<S>>::same_name(item, other);
            }
        }
    }
    fresh
}

#[cfg(all(verus_keep_ghost, feature = "verus"))]
verus! {
/// Interpret a displacement against any stored set consistent with the library's answer.
/// The library still owes the insertion or removal of exactly this name.
spec fn persistent_edit<S, T: Stored<S>>(item: T, prior: Option<S>, removing: bool, changed: bool) -> bool {
    let name = <T as Stored<S>>::stored(item);
    &&& membership_transition(prior is Some, removing, changed, !removing)
    &&& forall|keys: Set<S>| #[trigger] keys.contains(name) == (prior is Some) ==> {
        let after = if removing { keys.remove(name) } else { keys.insert(name) };
        forall|other: T| {
            let was = keys.contains(<T as Stored<S>>::stored(other));
            let now = #[trigger] after.contains(<T as Stored<S>>::stored(other));
            &&& now == edited_member(other == item, was, removing)
            &&& (now != was) == (other == item && changed)
        }
    }
}

/// Group emptiness observed through caller keys agrees with the edited stored set.
spec fn visible_after_edit<S, T: Stored<S>>(item: T, keys: Set<S>, removing: bool) -> bool {
    exists|other: T| edited_member(other == item, keys.contains(#[trigger] <T as Stored<S>>::stored(other)), removing)
}

/// A first insertion makes a singleton and a last removal leaves an empty group.
/// A repeated edit can reach the same boundary without changing membership.
spec fn group_boundary<S>(name: S, prior: Option<S>, removing: bool, changed: bool) -> bool {
    let empty = Set::<S>::empty();
    let singleton = empty.insert(name);
    forall|keys: Set<S>| #[trigger] keys.contains(name) == (prior is Some) ==> {
        let at_boundary = if removing { keys.remove(name) == empty } else { keys.insert(name) == singleton };
        at_boundary == (keys == (if changed == removing { singleton } else { empty }))
    }
}

/// Undo only a change.
/// Reversing a repeated insertion or a missed removal would corrupt the snapshot.
spec fn restores_members<S>(stored: S, prior: Option<S>, removing: bool, changed: bool) -> bool {
    forall|keys: Set<S>| #[trigger] keys.contains(stored) == (prior is Some) ==> {
        let edited = if removing { keys.remove(stored) } else { keys.insert(stored) };
        let undone = if removing { edited.insert(stored) } else { edited.remove(stored) };
        (if changed { undone } else { edited }) == keys
    }
}

proof fn displacement_frames_members<S, T: Stored<S>>(item: T, prior: Option<S>, removing: bool)
    ensures
        forall|keys: Set<S>| #[trigger] visible_after_edit(item, keys, removing) == (
            (if removing { keys.remove(<T as Stored<S>>::stored(item)) } else { keys.insert(<T as Stored<S>>::stored(item)) })
                != Set::<S>::empty()),
        persistent_edit(item, prior, removing, if removing { prior is Some } else { prior is None }),
        group_boundary(<T as Stored<S>>::stored(item), prior, removing, if removing { prior is Some } else { prior is None }),
        restores_members(<T as Stored<S>>::stored(item), prior, removing, if removing { prior is Some } else { prior is None }),
{
    let name = <T as Stored<S>>::stored(item);
    assert forall|other: T| (#[trigger] <T as Stored<S>>::stored(other) == name) == (other == item) by {
        <T as Stored<S>>::same_name(other, item);
    }
    assert forall|keys: Set<S>| #[trigger] visible_after_edit(item, keys, removing) ==
        ((if removing { keys.remove(name) } else { keys.insert(name) }) != Set::<S>::empty()) by {
        let after = if removing { keys.remove(name) } else { keys.insert(name) };
        assert forall|other: T| after.contains(#[trigger] <T as Stored<S>>::stored(other))
            == edited_member(other == item, keys.contains(<T as Stored<S>>::stored(other)), removing) by {
            <T as Stored<S>>::same_name(other, item);
        }
        if after != Set::<S>::empty() {
            if !(exists|key: S| after.contains(key)) {
                assert(after =~= Set::<S>::empty());
            }
            let key = choose|key: S| after.contains(key);
            T::covers(key);
            let other = choose|other: T| <T as Stored<S>>::stored(other) == key;
            assert(after.contains(<T as Stored<S>>::stored(other)));
            assert(visible_after_edit(item, keys, removing));
        } else if visible_after_edit(item, keys, removing) {
            let other = choose|other: T| edited_member(other == item,
                keys.contains(#[trigger] <T as Stored<S>>::stored(other)), removing);
            assert(after.contains(<T as Stored<S>>::stored(other)));
        }
    }
    assert forall|keys: Set<S>| #[trigger] keys.contains(name) == (prior is Some) implies {
        let edited = if removing { keys.remove(name) } else { keys.insert(name) };
        let undone = if removing { edited.insert(name) } else { edited.remove(name) };
        (if (prior is Some) == removing { undone } else { edited }) == keys
    } by {
        if prior is Some {
            assert(keys.remove(name).insert(name) =~= keys);
            assert(keys.insert(name) =~= keys);
        } else {
            assert(keys.insert(name).remove(name) =~= keys);
            assert(keys.remove(name) =~= keys);
        }
    }
    let empty = Set::<S>::empty();
    let singleton = empty.insert(name);
    assert(singleton.remove(name) =~= empty);
    assert(singleton.insert(name) =~= singleton);
    assert(empty.remove(name) =~= empty);
    assert forall|keys: Set<S>| #[trigger] keys.contains(name) == (prior is Some) implies {
        let at_boundary = if removing { keys.remove(name) == empty } else { keys.insert(name) == singleton };
        at_boundary == (keys == (if prior is Some { singleton } else { empty }))
    } by {
        if keys.remove(name) == empty || keys.insert(name) == singleton {
            assert forall|other: S| #[trigger] keys.contains(other) == (other == name && prior is Some) by {
                if other != name {
                    assert(keys.remove(name).contains(other) == keys.contains(other));
                    assert(keys.insert(name).contains(other) == keys.contains(other));
                }
            }
            if prior is Some { assert(keys =~= singleton); } else { assert(keys =~= empty); }
        }
    }
}
}

/// The library reports the displaced item. Only an empty displacement means a new member.
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|name: S| #[trigger] call_requires(insert, (name,)),
    ensures exists|name: S, displaced: Option<S>| <T as Lent<S>>::lent(item, name)
        && #[trigger] call_ensures(insert, (name,), displaced) && out == (displaced is None)
        && persistent_edit::<S, S>(name, displaced, false, out)
        && group_boundary(name, displaced, false, out)
        && restores_members(name, displaced, false, out),
        faithful_name::<S, T>(item) ==> exists|prior: Option<S>|
            #[trigger] call_ensures(insert, (<T as Stored<S>>::stored(item),), prior) && out == (prior is None)
            && persistent_edit(item, prior, false, out)
            && (forall|keys: Set<S>| #[trigger] visible_after_edit(item, keys, false)
                == (keys.insert(<T as Stored<S>>::stored(item)) != Set::<S>::empty()))
            && group_boundary(<T as Stored<S>>::stored(item), prior, false, out)
            && restores_members(<T as Stored<S>>::stored(item), prior, false, out),
))]
fn enter_persistent<S, T: KeyOf<S>, F: FnOnce(S) -> Option<S>>(item: T, insert: F) -> bool {
    let name = item.into_stored();
    let displaced = insert(name);
    #[cfg(verus_keep_ghost)]
    proof! {
        displacement_frames_members::<S, S>(name, displaced, false);
        displacement_frames_members(item, displaced, false);
    }
    keyed_step::is_new(displaced)
}

/// The removal must use a name lent by the caller and report whether it returned an item.
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|probe: &S| #[trigger] call_requires(remove, (probe,)),
    ensures exists|name: S, removed: Option<S>| <T as Lent<S>>::lent(*item, name)
        && #[trigger] call_ensures(remove, (&name,), removed) && out == (removed is Some)
        && persistent_edit::<S, S>(name, removed, true, out)
        && group_boundary(name, removed, true, out)
        && restores_members(name, removed, true, out),
        faithful_name::<S, T>(*item) ==> exists|prior: Option<S>|
            #[trigger] call_ensures(remove, (&<T as Stored<S>>::stored(*item),), prior) && out == (prior is Some)
            && persistent_edit(*item, prior, true, out)
            && (forall|keys: Set<S>| #[trigger] visible_after_edit(*item, keys, true)
                == (keys.remove(<T as Stored<S>>::stored(*item)) != Set::<S>::empty()))
            && group_boundary(<T as Stored<S>>::stored(*item), prior, true, out)
            && restores_members(<T as Stored<S>>::stored(*item), prior, true, out),
))]
fn leave_persistent<S, T: KeyOf<S>, F: FnOnce(&S) -> Option<S>>(item: &T, remove: F) -> bool {
    let removed = lookup_named(item, remove);
    #[cfg(verus_keep_ghost)]
    proof! {
        let name = choose|name: S| <T as Lent<S>>::lent(*item, name)
            && #[trigger] call_ensures(remove, (&name,), removed);
        displacement_frames_members::<S, S>(name, removed, true);
        displacement_frames_members(*item, removed, true);
    }
    keyed_step::was_present(removed)
}

/// Believed of `imbl` and of the standard library, whose code no proof here reads. For the maps of `imbl` it holds of this map
/// alone and not of the maps that share its nodes.
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::external)]
mod believed {
    use super::{Ascending, Asked, BTreeMap, BTreeSet, Edited, EmptyGroup, KeyOf, Members, Ordered, Rows, Tables, bounds};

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
        fn get(&self, key: &K) -> Option<&V> { super::lookup_named::<S, _, _, _>(key, |k| imbl::OrdMap::get(self, k)) }
    }

    impl<S, K, V> Edited<K, V> for imbl::OrdMap<S, V>
    where S: Ord + Clone, K: KeyOf<S>, V: Clone {
        fn set(&mut self, key: K, made: V) { super::replace_named(key, made, |name, value| self.insert(name, value)); }
    }

    impl<K: Ord + Clone, V: Clone> Rows<K, V> for imbl::OrdMap<K, V> {
        fn take(&mut self, key: &K) -> Option<V> {
            super::lookup_named::<K, K, _, _>(key, |k| imbl::OrdMap::remove(self, k))
        }
    }

    impl<S, T> Asked<T> for BTreeSet<S>
    where S: Ord, T: KeyOf<S> {
        fn holds(&self, item: &T) -> bool { super::probe_named(item, |k| super::holds_named(self, item, k)) }
    }

    impl<S, T> Members<T> for BTreeSet<S>
    where S: Ord, T: KeyOf<S> {
        fn enter(&mut self, item: T) -> bool { super::enter_named(self, item) }
        fn leave(&mut self, item: &T) -> bool { super::probe_named(item, |k| super::leave_named(self, item, k)) }
    }

    impl<S, T> Members<T> for imbl::OrdSet<S>
    where S: Ord + Clone, T: KeyOf<S> {
        fn enter(&mut self, item: T) -> bool { super::enter_persistent(item, |name| self.insert(name)) }
        fn leave(&mut self, item: &T) -> bool { super::leave_persistent(item, |name| self.remove(name)) }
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
        forall|other: K| defined_entry(table, other, #[trigger] final(tables).held(other), old(tables).held(table)) == old(tables).held(other),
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
        forall|other: K| defined_entry(key, other, #[trigger] final(map).held(other), old(map).held(key)) == old(map).held(other),
))]
pub fn alter<K, V, M: Rows<K, V>, Change: FnOnce(Option<V>) -> Option<V>>(map: &mut M, key: K, change: Change) {
    let held = map.take(&key);
    if let Some(made) = change(held) { map.set(key, made); }
}

#[cfg_attr(not(test), expect(dead_code, reason = "All builds compile the same oracle, but only the collection tests call it."))]
#[path = "keyed/oracle.rs"]
#[allow(
    clippy::indexing_slicing, clippy::unwrap_used, clippy::manual_map, clippy::manual_range_contains,
    clippy::manual_is_multiple_of,
    reason = "Verus proves that nothing here panics and prefers explicit matches and comparisons.",
)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod oracle;

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    impl Ordered for i32 {}
    impl Ordered for u32 {}
    impl Ordered for i64 {}

    fn check_sparse_rows<I: DoubleEndedIterator<Item = (u32, u32)>>(
        rows: oracle::Slots,
        iter: impl Fn() -> I,
    ) {
        let page = oracle::sparse_page(rows);
        let size = oracle::slot_count(rows);
        for plan in 0..8 {
            let (mut start, mut end) = (0, size);
            let (a, b, c) = oracle::sparse_turns(plan);
            let mut cursor = iter();
            let mut rest = rows;
            let (mut low, mut high) = (None, None);
            for back in [a, b, c] {
                let (ranked, lo, hi) = oracle::sparse_advance(page, start, end, back);
                (start, end) = (lo, hi);
                let before = oracle::slot_count(rest);
                assert!(oracle::sparse_hint(before, cursor.size_hint()));
                let observed = if back { cursor.next_back() } else { cursor.next() };
                (rest, low, high) = oracle::sparse_row_step(rest, ranked, observed, low, high, back)
                    .expect("draw must consume the matching endpoint");
                assert!(oracle::sparse_cursor(size, (start, end), rest, cursor.size_hint()));
                assert!(oracle::sparse_remainder(rest, low, high));
            }
            assert!(oracle::sparse_exhausted(rest, cursor.next(), cursor.next_back()));
        }
    }

    fn check_sparse_members(rows: oracle::Slots, local: &BTreeSet<u32>, shared: &imbl::OrdSet<u32>) {
        let page = oracle::sparse_page(rows);
        let size = oracle::slot_count(rows);
        for plan in 0..8 {
            let (mut start, mut end) = (0, size);
            let (a, b, c) = oracle::sparse_turns(plan);
            let (mut left, mut right) = (local.iter().copied(), shared.iter().copied());
            let mut rest = rows;
            for back in [a, b, c] {
                let (ranked, lo, hi) = oracle::sparse_advance(page, start, end, back);
                (start, end) = (lo, hi);
                assert!(oracle::sparse_member_hints(rest, left.size_hint(), right.size_hint()));
                let (native, persistent) = if back {
                    (left.next_back(), right.next_back())
                } else {
                    (left.next(), right.next())
                };
                rest = oracle::sparse_member_step(rest, ranked, back, native, persistent)
                    .expect("both sets must consume the same endpoint");
                assert!(oracle::sparse_member_cursors(size, (start, end), rest, left.size_hint(), right.size_hint()));
            }
            assert!(oracle::sparse_members_done(
                rest, (left.next(), right.next()), (left.next_back(), right.next_back()),
            ));
        }
    }

    fn forward_pair<T, U>(
        mut rows: impl Iterator<Item = T>, size: usize, rank: usize, project: impl Fn(Option<T>) -> Option<U>,
    ) -> (Option<U>, Option<U>) {
        let lower = project(rows.nth(rank));
        let middle = rows.size_hint();
        let upper = project(rows.next());
        assert!(oracle::forward_pair_draws(
            size, rank, (lower.is_some(), upper.is_some()), middle, rows.size_hint(), rows.count(),
        ));
        (lower, upper)
    }

    fn reverse_pair<T>(mut rows: impl DoubleEndedIterator<Item = T>, size: usize, rank: usize) -> (Option<T>, Option<T>) {
        let upper = rows.nth_back(oracle::adjacent_back_skip(size, rank));
        let hint = rows.size_hint();
        let lower = rows.next_back();
        let end = rows.size_hint();
        let mut prefix = rows.rev().peekable();
        let has_prior = prefix.peek().is_some();
        assert!(oracle::reverse_pair_draws(
            size, rank, (upper.is_some(), lower.is_some()), hint, end, prefix.count(), has_prior,
        ));
        (upper, lower)
    }

    fn check_prefix_scans(tree: &BTreeMap<(u32, u32), u32>, rows: oracle::PrefixRows) {
        for after in oracle::slot_keys() {
            for through in oracle::slot_keys() {
                for odd in [false, true] {
                    let (start, end) = oracle::prefix_window(after, through);
                    let (low, high) = oracle::prefix_candidates(rows, after, through, odd);
                    let left = oracle::slot_page(low);
                    let right = oracle::slot_page(high);
                    let split = oracle::slot_hit_count(left);
                    let size = oracle::prefix_span(left, right);
                    let all = tree.iter().filter(|(k, v)| {
                        oracle::prefix_eligible(**k, **v, start, through, odd)
                    });
                    let scan = |cut, end| oracle::copy_prefix_hit(tree.first_where(
                        Some(&cut), Some(&end), |_, value| oracle::passes_filter(*value, odd),
                    ));
                    let maximum = oracle::copy_prefix_hit(all.clone().next_back());
                    let penultimate = oracle::copy_prefix_hit(all.clone().nth_back(1));
                    let first_hit = oracle::copy_prefix_hit(all.clone().next());
                    let mut cut = start;
                    let mut previous = None;
                    let mut eligible = all.clone();
                    for rank in 0..=size {
                        assert!(oracle::prefix_cut(start, rank, previous, cut));
                        let found = scan(cut, end);
                        let divider = oracle::prefix_divider(cut);
                        let lower = scan(cut, divider);
                        let upper = scan(divider, end);
                        assert!(oracle::prefix_halves(left, right, rank, lower, upper));
                        assert!(oracle::prefix_partition(lower, upper, found));
                        let mut reverse = all.clone();
                        let back = oracle::copy_prefix_hit(reverse.nth_back(oracle::prefix_back_skip(size, rank)));
                        assert!(oracle::prefix_mirror(size, rank, found, oracle::prefix_ranked(left, right, rank), back));
                        assert!(oracle::prefix_side(split, rank, found));
                        let prior = oracle::copy_prefix_hit(reverse.clone().next_back());
                        assert!(oracle::prefix_prior(rank, cut, found, prior));
                        assert!(oracle::prefix_step(
                            cut, oracle::prefix_next(rows, cut, through, odd), found,
                            oracle::copy_prefix_hit(eligible.next()),
                        ), "{rows:?} {cut:?} {through} {odd} {found:?}");
                        let remaining = eligible.clone().count();
                        let before = reverse.clone().count();
                        let first = oracle::copy_prefix_hit(reverse.clone().next());
                        let next = oracle::copy_prefix_hit(eligible.clone().next());
                        let last = oracle::copy_prefix_hit(eligible.clone().next_back());
                        assert!(oracle::prefix_head_matches(left, right, rank, first, prior));
                        assert!(oracle::prefix_tail_matches(left, right, rank, next, last));
                        assert!(oracle::prefix_endpoints(before, first, prior));
                        assert!(oracle::prefix_endpoints(remaining, next, last));
                        assert!(oracle::prefix_crossing(split, rank, found, next));
                        let head = |tag| reverse.clone().filter(|(k, _)| oracle::prefix_selection(**k, tag)).count();
                        let tail = |tag| eligible.clone().filter(|(k, _)| oracle::prefix_selection(**k, tag)).count();
                        assert!(oracle::prefix_head_counts(size, split, rank, head(0), head(1)));
                        assert!(oracle::prefix_tail_counts(size, split, rank, tail(0), tail(1)));
                        let ceiling = oracle::prefix_ceiling(through, found);
                        assert!(oracle::prefix_clipped(found, ceiling, scan(cut, ceiling)));
                        let gap = oracle::prefix_gap_end(found, end);
                        assert!(oracle::prefix_gap(cut, gap, scan(cut, gap)));
                        assert!(oracle::prefix_singleton(ceiling, found, scan(gap, ceiling)));
                        let suffix = scan(ceiling, end);
                        assert!(oracle::prefix_restart(found, next, suffix));

                        use std::ops::Bound::{Excluded, Included};
                        let window = |lo, hi| tree.range((Excluded(lo), Included(hi)))
                            .filter(|(_, value)| oracle::passes_filter(**value, odd));
                        let mut lower_rows = window(start, ceiling);
                        let mut upper_rows = window(ceiling, end);
                        assert!(oracle::prefix_lower_hint(size, rank, lower_rows.size_hint()));
                        assert!(oracle::prefix_upper_hint(size, rank, upper_rows.size_hint()));
                        assert!(oracle::prefix_split_counts(size, rank, lower_rows.clone().count(), upper_rows.clone().count()));
                        assert!(oracle::prefix_split_scan(
                            first_hit, scan(start, ceiling), oracle::copy_prefix_hit(lower_rows.clone().next()), suffix, next,
                        ));
                        let lower_max = oracle::copy_prefix_hit(lower_rows.next_back());
                        let upper_min = oracle::copy_prefix_hit(upper_rows.clone().next());
                        assert!(oracle::prefix_split_min(rank, size, suffix, upper_min));
                        assert!(oracle::prefix_split_order(lower_max, upper_min));
                        assert!(oracle::prefix_split_max(found, maximum, lower_max));
                        assert!(oracle::prefix_split_penultimate(
                            rank, found, prior, penultimate, oracle::copy_prefix_hit(lower_rows.next_back()),
                        ));
                        assert!(oracle::prefix_split_tail(next, maximum, oracle::copy_prefix_hit(upper_rows.next_back())));
                        assert!(oracle::prefix_after_max(size, rank, upper_rows.clone().count()));
                        for (rest, mut front) in [
                            (oracle::prefix_lower_rest(size, rank), lower_rows),
                            (oracle::prefix_upper_rest(size, rank), upper_rows),
                        ] {
                            let count = front.clone().count();
                            assert!(oracle::prefix_rest_span(size, rest, count, front.size_hint()));
                            let tags = |tag| front.clone().filter(|(k, _)| oracle::prefix_selection(**k, tag)).count();
                            assert!(oracle::prefix_rest_counts(split, rest, tags(0), tags(1)));
                            let mut back = front.clone();
                            let first = oracle::copy_prefix_hit(front.clone().next());
                            let last = oracle::copy_prefix_hit(back.clone().next_back());
                            assert!(oracle::prefix_rest_edges(left, right, rest, first, last));
                            assert!(oracle::prefix_endpoints(count, first, last));
                            assert!(oracle::prefix_double_draw(
                                count, first, last,
                                (oracle::copy_prefix_hit(front.next()), oracle::copy_prefix_hit(front.next_back())),
                                (oracle::copy_prefix_hit(back.next_back()), oracle::copy_prefix_hit(back.next())),
                                (front.count(), back.count()),
                            ));
                        }
                        let (valid, resume) = oracle::prefix_progress(size, rank, found, before, remaining);
                        assert!(valid);
                        let Some(key) = resume else { break };
                        previous = found;
                        cut = key;
                    }
                }
            }
        }
    }

    #[test]
    fn borrowed_edits_preserve_sibling_prefixes_and_scans_cross_the_cut() {
        type Key = (u32, u32);
        let keys = oracle::prefix_keys();
        let hit = Some(((1, 0), 7));
        assert_eq!(oracle::prefix_lower_rest(4, 4), (0, 2));
        assert_eq!(oracle::prefix_upper_rest(4, 3), (4, 4));
        assert!(!oracle::prefix_rest_counts(2, (1, 3), 2, 0));
        assert!(!oracle::prefix_rest_span(4, (1, 3), 2, (0, Some(1))));
        assert!(!oracle::prefix_rest_front(1, hit, hit, (hit, hit)));
        assert!(!oracle::prefix_rest_back(1, hit, hit, (hit, hit)));
        assert!(!oracle::prefix_rest_middle(3, 1, 0));
        assert!(!oracle::prefix_partition(hit, None, hit));
        assert!(!oracle::prefix_partition(None, hit, None));
        assert!(!oracle::prefix_step((1, 0), hit, hit, hit));
        assert!(!oracle::prefix_step((0, u32::MAX), hit, hit, None));
        assert_eq!(oracle::prefix_predecessor((0, 0)), (0, 0));
        assert_eq!(oracle::prefix_gap_end(hit, (1, 7)), (0, u32::MAX));
        assert!(!oracle::prefix_gap((0, 0), (0, 1), hit));
        assert!(!oracle::prefix_singleton((1, 0), hit, None));
        assert!(!oracle::prefix_cut((0, 0), 1, hit, (0, 0)));
        assert!(!oracle::prefix_restart(None, hit, hit));
        assert!(!oracle::prefix_exhausted(None, 1));
        assert!(!oracle::prefix_exhausted(hit, 0));
        assert!(!oracle::prefix_complete(2, 1, None, 0));
        assert_eq!(oracle::prefix_advance(2, 0, hit, 0), (false, Some((1, 0))));
        assert!(!oracle::prefix_endpoints(2, hit, hit));
        assert!(!oracle::prefix_crossing(1, 0, hit, Some(((1, 1), 9))));
        assert!(!oracle::prefix_head_counts(4, 1, 2, 2, 0));
        assert!(!oracle::prefix_tail_counts(4, 2, 0, 2, 1));
        assert!(!oracle::prefix_mirror(1, 0, hit, hit, Some(((1, 0), 8))));
        assert!(!oracle::prefix_side(1, 0, hit));
        assert!(!oracle::prefix_residue(2, 1, 0, 0));
        assert!(!oracle::prefix_prior(1, (0, u32::MAX), hit, Some(((0, 1), 7))));
        assert!(!oracle::prefix_clipped(hit, (1, 1), hit));
        assert!(!oracle::prefix_isolated((0, 0), None, (1, 0), Some(7), None));
        assert!(!oracle::prefix_fork_member(Some(7), None, false, false));
        assert_eq!(oracle::prefix_suffix_first(0, Some(8), Some(7), true), hit);
        for left in oracle::slot_cases() {
            for right in oracle::slot_cases() {
                let mut rows = (left, right);
                let mut tree = BTreeMap::<Key, u32>::new();
                let mut shared = SharedMap::<Key, u32>::new();
                let (mut members, native) = oracle::prefix_fresh_probe::<BTreeSet<Key>>((0, u32::MAX));
                let (mut group, persistent) = oracle::prefix_fresh_probe::<imbl::OrdSet<Key>>((1, u32::MAX));
                assert_eq!(native, (true, true, false, true, true));
                assert_eq!(persistent, native);
                for key in keys {
                    if let Some(value) = oracle::prefix_value(rows, key) {
                        tree.insert(key, value);
                        shared.insert(key, value);
                        members.insert(key);
                        group.insert(key);
                    }
                }
                for key in keys {
                    let borrowed = oracle::prefix_borrow(&key);
                    let peer = oracle::prefix_peer(key);
                    let sibling = oracle::prefix_borrow(&peer);
                    let original = oracle::prefix_value(rows, key);
                    for made in oracle::prefix_edits(original) {
                        let before = rows;
                        let saved = shared.clone();
                        let saved_group = group.clone();
                        let retained = oracle::prefix_value(before, peer);
                        let prior = oracle::prefix_value(rows, key);
                        match made {
                            Some(value) => {
                                let read = oracle::prefix_write_pair(&mut shared, borrowed, sibling, value);
                                let (added, held) = oracle::prefix_enter_pair(&mut members, borrowed, sibling);
                                assert!(oracle::prefix_edit_matches(read, made, retained));
                                assert!(oracle::prefix_sibling_matches(read.1, held, retained));
                                assert!(oracle::prefix_insert(
                                    prior, tree.insert(key, value), added, group.enter(borrowed),
                                ));
                            }
                            None => {
                                let (taken, kept) = oracle::prefix_take_pair(&mut shared, key, peer);
                                let (removed, held) = oracle::prefix_leave_pair(&mut members, borrowed, sibling);
                                assert!(oracle::prefix_sibling_matches(kept, held, retained));
                                assert!(oracle::prefix_remove(
                                    prior, (tree.remove(&key), taken), removed, group.leave(&borrowed),
                                ));
                            }
                        }
                        rows = oracle::prefix_edit(rows, key, made);
                        assert!(oracle::prefix_saved_extent(before, saved.len(), saved_group.len()));
                        assert!(oracle::prefix_saved_empty(before, &saved_group));
                        assert!(oracle::prefix_tree_probe(before, key, peer, made, oracle::prefix_read_pair(&tree, key, peer)));
                        for odd in [false, true] {
                            let suffix = key.1;
                            let visits = std::cell::Cell::new(0usize);
                            let found = tree.first_where(None, Some(&oracle::prefix_suffix_bound(key)), |k, v| {
                                visits.set(visits.get() + 1);
                                oracle::prefix_suffix_match(*k, *v, suffix, odd)
                            });
                            assert!(oracle::prefix_scan_result(rows, suffix, odd, oracle::copy_prefix_hit(found), visits.get()));
                        }
                        assert!(oracle::prefix_extent(rows, (tree.len(), shared.len(), members.len(), group.len())));
                        assert!(oracle::prefix_empty_versions(before, rows, (
                            EmptyGroup::<Key>::is_none(&members), EmptyGroup::<Key>::is_none(&group),
                            EmptyGroup::<(u32, &u32)>::is_none(&members), EmptyGroup::<(u32, &u32)>::is_none(&group),
                        ), (
                            EmptyGroup::<Key>::is_none(&saved_group), EmptyGroup::<(u32, &u32)>::is_none(&saved_group),
                        )));
                        for probe in keys {
                            let alias = oracle::prefix_borrow(&probe);
                            let previous = oracle::prefix_value(before, probe);
                            let expected = oracle::prefix_value(rows, probe);
                            assert!(oracle::prefix_fork_lookup(&saved, &shared, alias, previous, expected));
                            assert!(oracle::prefix_isolated(key, made, probe, previous, expected));
                            assert!(oracle::prefix_read_versions(before, rows, probe, (
                                Tables::get(&tree, &probe).copied(),
                                Tables::get(&shared, &probe).copied(), Tables::get(&shared, &alias).copied(),
                            ), (
                                Tables::get(&saved, &probe).copied(), Tables::get(&saved, &alias).copied(),
                            )));
                            assert!(oracle::prefix_member_versions(before, rows, probe, (
                                members.holds(&probe), members.holds(&alias), group.contains(&probe),
                            ), saved_group.contains(&probe)));
                        }
                        let (mut replay, mut local, mut fork) = (shared.clone(), members.clone(), group.clone());
                        assert!(oracle::prefix_replay(&mut replay, &mut local, &mut fork, key, made));
                        assert_eq!((&replay, &local, &fork), (&shared, &members, &group));
                        check_prefix_scans(&tree, rows);
                    }
                    assert!(oracle::prefix_restored(rows, (left, right)));
                }
            }
        }
    }

    #[test]
    fn cursor_checks_reject_wrong_ends_missing_neighbors_and_stale_hints() {
        let rows = (Some(7), None, Some(8));
        let low = Some((0, 7));
        let high = Some((u32::MAX, 8));
        assert_eq!(oracle::sparse_row_step(rows, high, high, None, None, false), None);
        assert_eq!(oracle::sparse_row_step(rows, low, low, None, None, false), Some(((None, None, Some(8)), low, None)));
        assert_eq!(oracle::sparse_member_step(rows, high, true, Some(u32::MAX), Some(0)), None);
        let empty = (0, Some(0));
        let one = (1, Some(1));
        assert!(!oracle::forward_pair_draws(2, 0, (true, false), one, empty, 0));
        assert!(!oracle::reverse_pair_draws(2, 0, (true, true), empty, empty, 0, false));
        assert!(!oracle::mixed_cursor_step(1, 0, (one, empty), (empty, empty)));
        assert!(!oracle::ranked_neighbors(1, 2, (1, 1, 1), None, low, None));
        let hit = Some(((0, 1), 7));
        assert!(!oracle::prefix_double_draw(1, hit, hit, (hit, None), (hit, hit), (0, 0)));
        assert_eq!(oracle::prefix_progress(1, 0, hit, 1, 0), (false, Some((0, 1))));
    }

    #[test]
    fn prefix_checks_reject_stale_views_early_stops_and_repairs() {
        let empty = (None, None, None);
        let prior = ((Some(8), None, None), (Some(7), None, None));
        let live = (empty, prior.1);
        let hit = Some(((1, 0), 7));
        assert!(!oracle::prefix_scan_result(prior, 0, true, hit, 1));
        assert!(!oracle::prefix_scan_result(prior, 0, false, Some(((0, 0), 8)), 2));
        assert!(!oracle::prefix_scan_result(prior, 1, true, None, 1));
        assert!(!oracle::prefix_tree_probe(prior, (0, 0), (1, 0), None, (None, None)));
        assert!(!oracle::prefix_read_versions(prior, live, (0, 0), empty, (Some(8), None)));
        assert!(!oracle::prefix_member_versions(prior, live, (0, 0), (false, true, false), true));
        assert!(!oracle::prefix_empty_versions(prior, live, (false, false, false, true), (false, false)));
        let key = (1, 0);
        let mut map = SharedMap::<(u32, u32), u32>::new();
        let mut local = BTreeSet::<(u32, u32)>::new();
        let mut shared = imbl::OrdSet::<(u32, u32)>::new();
        assert!(!oracle::prefix_replay(&mut map, &mut local, &mut shared, key, Some(7)));
        assert!(oracle::prefix_replay(&mut map, &mut local, &mut shared, key, Some(7)));
        shared.remove(&key);
        assert!(!oracle::prefix_replay(&mut map, &mut local, &mut shared, key, Some(7)));
        assert!(!oracle::prefix_replay(&mut map, &mut local, &mut shared, key, None));
        assert!(oracle::prefix_replay(&mut map, &mut local, &mut shared, key, None));
    }

    fn agrees_table<'a, M, I>(map: &'a M, plain: &[(u32, u32)])
    where
        M: Tables<u32, u32>,
        &'a M: IntoIterator<Item = (&'a u32, &'a u32), IntoIter = I>,
        I: DoubleEndedIterator<Item = (&'a u32, &'a u32)>,
    {
        let front: Vec<_> = map.into_iter().map(oracle::copy_row).collect();
        let back: Vec<_> = map.into_iter().rev().map(oracle::copy_row).collect();
        assert!(oracle::map_walk(plain, &front, &back), "{plain:?} {front:?} {back:?}");
        for skip in 0..=front.len() {
            assert!(oracle::cut_hints(
                front.len(), skip, map.into_iter().take(skip).size_hint(), map.into_iter().skip(skip).size_hint(),
            ));
            assert!(oracle::split_count(
                front.len(), skip, map.into_iter().take(skip).count(), map.into_iter().skip(skip).count(),
            ));
            assert!(oracle::prefix_ends(
                front.len(), skip, oracle::hit_key(map.into_iter().take(skip).next()),
                oracle::hit_key(map.into_iter().take(skip).last()),
            ));
            let mut forward = map.into_iter();
            let mut reverse = map.into_iter();
            let left = oracle::copy_hit(forward.nth(skip));
            let right = oracle::copy_hit(reverse.nth_back(skip));
            let suffix = || map.into_iter().skip(skip);
            assert!(oracle::cursor_ends(
                front.len(), skip, oracle::hit_key(suffix().next()), oracle::hit_key(suffix().last()),
            ));
            let middle = || map.into_iter().take(oracle::suffix_length(front.len(), skip)).skip(skip);
            let mirrored = || map.into_iter().rev().take(oracle::suffix_length(front.len(), skip)).skip(skip);
            assert!(oracle::middle_count(front.len(), skip, middle().count()));
            assert!(oracle::middle_mirror(
                oracle::hit_key(middle().next()), oracle::hit_key(middle().last()),
                oracle::hit_key(mirrored().next()), oracle::hit_key(mirrored().last()),
            ));
            assert!(oracle::cursor_middle(
                front.len(), skip, oracle::hit_key(middle().next()), oracle::hit_key(middle().last()),
            ));
            let mut low_tail = map.into_iter();
            let mut high_tail = map.into_iter();
            let _ = low_tail.nth(skip);
            let _ = high_tail.nth_back(skip);
            let remaining = high_tail.count();
            assert!(oracle::rank_residue(front.len(), skip, right.is_some(), remaining));
            assert!(oracle::nth_balance(front.len(), skip, oracle::row_key(left), low_tail.count(), remaining));
            assert!(oracle::row_cut_mirror(left, back.iter().rev().nth(skip).copied(), front.len(), skip));
            assert!(oracle::map_reverse_position(&front, skip, right));
            assert!(oracle::reverse_cut_order(
                skip, front.len(), oracle::hit_key(map.into_iter().rev().take(skip).last()), oracle::row_key(right),
            ));
            let successor = map.into_iter().skip(skip).nth(1);
            let predecessor = map.into_iter().rev().skip(skip).nth(1);
            assert!(oracle::skip_gap(front.len(), skip, oracle::row_key(left), oracle::hit_key(successor)));
            assert!(oracle::neighbor_keys(oracle::row_key(left), oracle::hit_key(successor), true));
            assert!(oracle::neighbor_keys(oracle::row_key(right), oracle::hit_key(predecessor), false));
            assert!(oracle::reverse_neighbor(front.len(), skip, oracle::row_key(right), oracle::hit_key(predecessor)));
            let suffix = oracle::suffix_length(front.len(), skip);
            assert!(oracle::cursor_interior(
                front.len(), skip, map.into_iter().take(suffix).skip(skip).count(),
                map.into_iter().rev().take(suffix).skip(skip).count(),
            ));
            assert!(oracle::mirrored_boundary(
                front.len(), skip, oracle::hit_key(map.into_iter().take(skip).last()), oracle::row_key(left),
                (oracle::hit_key(map.into_iter().rev().nth(suffix)),
                 oracle::hit_key(map.into_iter().rev().take(suffix).last())),
            ), "{skip} {front:?}");
            assert!(oracle::map_skip(&front, skip, left, right), "{skip} {front:?}");
            let mut low = map.into_iter();
            let mut high = map.into_iter();
            let _ = low.next_back();
            let _ = high.next();
            assert!(oracle::map_trimmed(
                &front, skip, oracle::copy_hit(low.nth(skip)), oracle::copy_hit(high.nth_back(skip)),
            ), "{skip} {front:?}");
            assert!(oracle::map_successors(
                &front, skip, oracle::copy_hit(successor), oracle::copy_hit(predecessor),
            ), "{skip} {front:?}");
            assert!(oracle::skip_order(front.len(), skip, oracle::row_key(left), oracle::row_key(right)));
            assert!(oracle::map_double_skip(
                &front, skip, oracle::copy_hit(map.into_iter().skip(skip).nth(skip)),
                oracle::copy_hit(map.into_iter().rev().skip(skip).nth(skip)),
            ), "{skip} {front:?}");
            assert!(oracle::map_prefix(
                &front, skip, oracle::copy_hit(map.into_iter().take(skip).last()),
                oracle::copy_hit(map.into_iter().rev().take(skip).last()),
            ), "{skip} {front:?}");
            let mut up = map.into_iter();
            let mut down = map.into_iter();
            let _ = up.nth(skip);
            let _ = down.nth_back(skip);
            assert!(oracle::map_cross(
                &front, skip, oracle::copy_hit(up.nth_back(skip)), oracle::copy_hit(down.nth(skip)),
            ), "{skip} {front:?}");
            assert!(oracle::cross_hints(front.len(), skip, up.size_hint(), down.size_hint()));
            assert!(oracle::cross_count(front.len(), skip, up.count(), down.count()));
            let (used, endpoints, consumed) = oracle::walk_consumption(front.len(), skip);
            assert!(oracle::skip_progress(front.len(), skip, used, endpoints, consumed));
            assert!(oracle::cursor_balance(
                front.len(), skip, map.into_iter().skip(used).count(),
                map.into_iter().rev().skip(used).count(),
            ));
            assert!(oracle::walk_hints(front.len(), used, forward.size_hint(), reverse.size_hint()));
            assert!(oracle::map_after_skip(
                &front, skip, oracle::copy_hit(forward.next_back()), oracle::copy_hit(reverse.next()),
            ), "{skip} {front:?}");
            assert!(oracle::map_inner_skip(
                &front, skip, oracle::copy_hit(forward.next()), oracle::copy_hit(reverse.next_back()),
            ), "{skip} {front:?}");
            assert!(oracle::walk_hints(front.len(), endpoints, forward.size_hint(), reverse.size_hint()));
            assert!(oracle::map_remainder(
                &front, skip, oracle::copy_hit(forward.next()), oracle::copy_hit(reverse.next_back()),
            ), "{skip} {front:?}");
            assert!(oracle::walk_hints(front.len(), consumed, forward.size_hint(), reverse.size_hint()));
            assert!(oracle::walk_balance(front.len(), consumed, forward.count(), reverse.count()));
            assert!(oracle::map_tail(
                &front, skip, oracle::copy_hit(map.into_iter().skip(skip).last()),
                oracle::copy_hit(map.into_iter().rev().skip(skip).last()),
            ), "{skip} {front:?}");
        }
        let mut mixed = map.into_iter();
        let mut mirrored = map.into_iter().rev();
        for turn in 0..front.len() {
            let hints = (mixed.size_hint(), mirrored.size_hint());
            let (item, opposite) = if oracle::from_back(turn) {
                (mixed.next_back(), mirrored.next_back())
            } else {
                (mixed.next(), mirrored.next())
            };
            assert!(oracle::map_meeting(front.len(), turn, oracle::copy_hit(item), oracle::copy_hit(opposite)));
            assert!(oracle::mixed_cursor_step(front.len(), turn, hints, (mixed.size_hint(), mirrored.size_hint())));
            assert!(oracle::opposed_keys(
                front.len(), turn, oracle::hit_key(item), oracle::hit_key(opposite),
            ));
            assert!(oracle::mixed_map_pair(&front, turn, oracle::copy_hit(item), oracle::copy_hit(opposite)), "{turn} {front:?}");
        }
        assert!(oracle::mixed_done(mirrored.next(), mirrored.next_back(), mirrored.size_hint()));
        assert!(oracle::walk_hints(front.len(), front.len(), mixed.size_hint(), mirrored.size_hint()));
        assert!(oracle::mixed_done(mixed.next(), mixed.next_back(), mixed.size_hint()));
        assert!(oracle::outside_map(map));
        let failure = oracle::lookup_failure(map, plain);
        if let Some((key, expected, actual)) = failure {
            let (reproduced, model) = oracle::replay_table(map, plain, key, expected, actual);
            assert!(reproduced, "{key} expected={expected:?} model={model:?} actual={actual:?}");
            panic!("{key} expected={expected:?} actual={actual:?}");
        }
    }

    fn agrees_ascending<'a, M, I>(map: &'a M, plain: &[(u32, u32)])
    where
        M: Ascending<u32, u32>,
        &'a M: IntoIterator<Item = (&'a u32, &'a u32), IntoIter = I>,
        I: DoubleEndedIterator<Item = (&'a u32, &'a u32)>,
    {
        agrees_table(map, plain);
        for key in oracle::map_probes() {
            let after = oracle::singleton_start(key);
            let hit = first_in_window(map, after.as_ref(), Some(&key));
            let lower = map.into_iter().take_while(|(k, _)| oracle::rank_prefix(**k, key, false)).count();
            let through = map.into_iter().take_while(|(k, _)| oracle::rank_prefix(**k, key, true)).count();
            let mut cursor = map.into_iter();
            let at = oracle::copy_hit(cursor.nth(lower));
            assert!(oracle::singleton_residue(key, plain.len(), lower, oracle::copy_hit(hit), at, cursor.count()));
            let mut reverse = map.into_iter();
            let floor = oracle::copy_hit(reverse.nth_back(oracle::suffix_length(plain.len(), through)));
            let above = map.into_iter().rev().take_while(|(k, _)| oracle::rank_prefix(key, **k, false)).count();
            assert!(oracle::ranked_neighbors(
                key, plain.len(), (lower, through, above), oracle::copy_hit(hit), floor, at,
            ));
            let mut reverse = reverse.rev().peekable();
            assert!(oracle::before_floor(key, through, floor, oracle::copy_hit(reverse.peek().copied())));
            let mut minimum = None;
            let rest = reverse.enumerate().inspect(|(offset, entry)| {
                let current = oracle::copy_row(*entry);
                let forward = plain.iter().filter(|row| oracle::rank_prefix(row.0, current.0, false)).count();
                let pair = forward_pair(map.into_iter(), plain.len(), forward, oracle::copy_hit);
                let backward = reverse_pair(map.into_iter().map(oracle::copy_row), plain.len(), forward);
                assert!(oracle::floor_scan_step(
                    &mut minimum, floor, current, key, oracle::get(plain, current.0),
                    (oracle::suffix_length(through, 1), *offset, forward),
                    pair, backward,
                ));
            }).count();
            assert!(oracle::floor_minimum(key, through, minimum, oracle::copy_hit(map.into_iter().next())));
            assert!(oracle::floor_cursor(key, plain.len(), through, oracle::copy_hit(hit), floor, rest));
            assert!(oracle::ranked_singleton(key, oracle::copy_hit(hit), at, lower, through), "{key}");
            assert!(oracle::singleton_floor(
                key, oracle::copy_hit(hit), oracle::copy_hit(map.into_iter().take(through).last()),
            ));
            assert!(oracle::singleton_ceiling(
                key, oracle::copy_hit(hit), oracle::copy_hit(map.into_iter().nth(lower)),
            ));
            assert!(oracle::singleton_position(
                key, lower, through, oracle::hit_key(map.into_iter().nth(lower)), oracle::hit_key(hit),
            ));
            assert!(oracle::singleton_neighbors(
                key, oracle::hit_key(map.into_iter().take(lower).last()), oracle::hit_key(map.into_iter().nth(through)),
                lower, through, plain.len(),
            ));
            assert!(oracle::rank_window(
                key, oracle::hit_key(map.into_iter().take(through).last()),
                oracle::hit_key(map.into_iter().nth(lower)), hit.is_some(),
            ), "{key}");
            assert!(oracle::singleton_range(key, oracle::read_value(map, key), oracle::copy_hit(hit)), "{key}");
            let odd = map.first_where(after.as_ref(), Some(&key), |_, v| oracle::accepts_value(*v, true));
            assert!(oracle::odd_singleton(key, oracle::read_value(map, key), oracle::copy_hit(odd)), "{key}");
            let even = map.first_where(after.as_ref(), Some(&key), |_, v| oracle::accepts_even(*v));
            assert!(oracle::even_singleton(oracle::copy_hit(hit), oracle::copy_hit(even)), "{key}");
            assert!(oracle::singleton_partition(
                oracle::copy_hit(hit), oracle::copy_hit(odd), oracle::copy_hit(even),
            ), "{key}");
        }
        let mut unfiltered = None;
        for case in oracle::range_cases() {
            let (after, through, odd) = oracle::range_case(case);
            let accepts = |_: &u32, value: &u32| oracle::accepts_value(*value, odd);
            let hit = map.first_where(after.as_ref(), through.as_ref(), accepts);
            let first_odd = map.first_where(after.as_ref(), through.as_ref(), |_, v| oracle::accepts_value(*v, true));
            let first_even = map.first_where(after.as_ref(), through.as_ref(), |_, v| oracle::accepts_even(*v));
            let all = first_in_window(map, after.as_ref(), through.as_ref());
            let cut = oracle::resume_key(after, oracle::copy_hit(all));
            let following = first_in_window(map, cut.as_ref(), through.as_ref());
            assert!(oracle::neighbor_keys(oracle::hit_key(all), oracle::hit_key(following), true));
            assert!(oracle::parity_separation(
                oracle::hit_key(first_odd), oracle::hit_key(first_even), oracle::hit_key(following),
            ), "{case}");
            assert!(oracle::parity_values(oracle::hit_value(first_odd), oracle::hit_value(first_even)), "{case}");
            assert!(oracle::parity_minimum(
                oracle::copy_hit(all), oracle::copy_hit(first_odd), oracle::copy_hit(first_even),
            ), "{case}");
            let (end, start) = oracle::split_range(after, through, 12);
            let left = map.first_where(after.as_ref(), end.as_ref(), accepts);
            let right = map.first_where(start.as_ref(), through.as_ref(), accepts);
            let (matches, found, expected) = oracle::check_range_case(plain, hit, case);
            assert!(oracle::selected_parity(odd, found, oracle::copy_hit(all), oracle::copy_hit(first_odd)), "{case}");
            let (left, right) = (oracle::copy_hit(left), oracle::copy_hit(right));
            assert!(oracle::check_range(plain, left, after, end, odd).0, "{case} left={left:?}");
            assert!(oracle::check_range(plain, right, start, through, odd).0, "{case} right={right:?}");
            let (resume, clip) = oracle::page_cuts(after, through, found);
            let clipped = map.first_where(after.as_ref(), clip.as_ref(), accepts);
            let tail = map.first_where(resume.as_ref(), clip.as_ref(), accepts);
            let second = oracle::copy_hit(map.first_where(resume.as_ref(), through.as_ref(), accepts));
            assert!(oracle::odd_prefix(found, second, oracle::copy_hit(first_odd)), "{case}");
            let next_odd = map.first_where(resume.as_ref(), through.as_ref(), |_, v| oracle::accepts_value(*v, true));
            let next_even = map.first_where(resume.as_ref(), through.as_ref(), |_, v| oracle::accepts_even(*v));
            assert!(oracle::resumed_parity(
                odd, second, oracle::copy_hit(next_odd), oracle::copy_hit(next_even),
            ), "{case}");
            let (after_second, end_second) = oracle::page_cuts(resume, through, second);
            let third = oracle::copy_hit(map.first_where(after_second.as_ref(), through.as_ref(), accepts));
            assert!(oracle::third_hit(found, second, third), "{case} {found:?} {second:?} {third:?}");
            assert!(oracle::check_range(plain, third, after_second, through, odd).0, "{case} {third:?}");
            let until_second = |cut: Option<u32>| {
                oracle::copy_hit(map.first_where(cut.as_ref(), end_second.as_ref(), accepts))
            };
            assert!(oracle::clipped_second(
                found, second, until_second(after), until_second(resume), until_second(after_second),
            ), "{case}");
            assert!(oracle::range_page(found, second, after, through, odd), "{case} {found:?} {second:?}");
            assert!(oracle::page_lookup(map, found, second), "{case}");
            assert!(oracle::check_range(plain, second, resume, through, odd).0, "{case} {second:?}");
            let left_cut = oracle::resume_key(after, left);
            let right_cut = oracle::resume_key(start, right);
            let left_next = oracle::copy_hit(map.first_where(left_cut.as_ref(), end.as_ref(), accepts));
            let right_next = oracle::copy_hit(map.first_where(right_cut.as_ref(), through.as_ref(), accepts));
            assert!(oracle::range_page(left, left_next, after, end, odd), "{case}");
            assert!(oracle::range_page(right, right_next, start, through, odd), "{case}");
            assert!(oracle::check_range(plain, left_next, left_cut, end, odd).0, "{case}");
            assert!(oracle::check_range(plain, right_next, right_cut, through, odd).0, "{case}");
            assert!(oracle::page_partition(left, left_next, right, right_next, 12), "{case}");
            assert!(oracle::joined_second(second, left, left_next, right, right_next), "{case}");
            let left_resume = oracle::resume_key(left_cut, left_next);
            let right_resume = oracle::resume_key(right_cut, right_next);
            let left_third = oracle::copy_hit(map.first_where(left_resume.as_ref(), end.as_ref(), accepts));
            let right_third = oracle::copy_hit(map.first_where(right_resume.as_ref(), through.as_ref(), accepts));
            assert!(oracle::partition_hits(left_third, right_third, 12), "{case}");
            assert!(oracle::joined_third(
                third, [left, left_next, left_third], [right, right_next, right_third],
            ), "{case}");
            let (third_cut, third_end) = oracle::page_cuts(after_second, through, third);
            let fourth = oracle::copy_hit(map.first_where(third_cut.as_ref(), through.as_ref(), accepts));
            let left_cut = oracle::resume_key(left_resume, left_third);
            let right_cut = oracle::resume_key(right_resume, right_third);
            let left_fourth = oracle::copy_hit(map.first_where(left_cut.as_ref(), end.as_ref(), accepts));
            let right_fourth = oracle::copy_hit(map.first_where(right_cut.as_ref(), through.as_ref(), accepts));
            assert!(oracle::page_window(left, left_next, left_third, left_fourth), "{case}");
            assert!(oracle::page_window(right, right_next, right_third, right_fourth), "{case}");
            assert!(oracle::joined_fourth(
                fourth, [left, left_next, left_third, left_fourth], [right, right_next, right_third, right_fourth],
            ), "{case}");
            assert!(oracle::page_fourth(third, fourth), "{case}");
            assert!(oracle::page_window(found, second, third, fourth), "{case}");
            assert!(oracle::page_distance(oracle::row_key(found), oracle::row_key(fourth)));
            let rows = || map.into_iter().map(oracle::copy_row);
            let selected: Vec<_> = rows().filter(|&row| oracle::page_member(row, after, through, odd)).collect();
            assert!(oracle::page_prefix(&selected, [found, second, third, fourth]), "{case}");
            let count = |lo, hi| rows().filter(|&row| oracle::page_member(row, lo, hi, odd)).count();
            assert!(oracle::page_remainders(
                selected.len(), count(resume, through), count(third_cut, through), found, fourth,
            ), "{case}");
            assert!(oracle::split_first(
                selected.len(), count(after, end), count(start, through), found, left, right,
            ), "{case}");
            assert!(oracle::clip_extent(
                found, oracle::copy_hit(clipped), oracle::copy_hit(tail), count(after, clip), count(resume, clip),
            ), "{case}");
            let span = || rows().filter(|&(key, _)| oracle::in_range(key, after, through));
            let mut backwards = span().rev().filter(|&(_, value)| oracle::accepts_value(value, odd));
            let last = backwards.next();
            assert!(oracle::map_reverse_position(&selected, 1, backwards.next()), "{case}");
            assert!(oracle::page_tail(&selected, last), "{case}");
            assert!(oracle::parity_counts(
                span().count(), span().filter(|&(_, v)| oracle::accepts_value(v, true)).count(),
                span().filter(|&(_, v)| oracle::accepts_even(v)).count(), odd, selected.len(),
            ), "{case}");
            assert!(oracle::check_range(plain, fourth, third_cut, through, odd).0, "{case}");
            assert!(oracle::third_page_clip(
                second, third,
                oracle::copy_hit(map.first_where(after_second.as_ref(), third_end.as_ref(), accepts)),
                oracle::copy_hit(map.first_where(third_cut.as_ref(), third_end.as_ref(), accepts)),
            ), "{case}");
            let (baseline, valid) = oracle::range_observation(map, case, unfiltered, found);
            assert!(valid, "{case} first={unfiltered:?} found={found:?}");
            assert!(oracle::filtered_map_hit(odd, unfiltered, found), "{case} {unfiltered:?} {found:?}");
            unfiltered = baseline;
            assert!(matches,
                "{after:?} {through:?} {odd} found={found:?} expected={expected:?}");
        }
    }

    #[test]
    fn reverse_scans_require_the_immediate_forward_successor() {
        let row = (1, 7);
        let next = Some((2, 8));
        let pair = (Some(row), next);
        let keys = (Some(1), Some(2));
        assert!(oracle::forward_pair_hints(3, 0, (2, Some(2)), (1, Some(1)), 1));
        assert!(!oracle::forward_pair_hints(3, 0, (0, Some(1)), (1, None), 1));
        assert!(!oracle::forward_pair_hints(3, 0, (3, None), (1, None), 1));
        let mut low = None;
        assert!(!oracle::floor_scan_step(
            &mut low, next, row, 2, Some(7), (1, 0, 0), pair, (next, Some((1, 6))),
        ));
        assert_eq!(low, None);
        assert!(oracle::floor_scan_step(
            &mut low, next, row, 2, Some(7), (1, 0, 0), pair, (next, Some(row)),
        ));
        assert_eq!(low, Some(row));
        assert!(oracle::forward_pair_residue(3, 0, (1, Some(1)), 1));
        assert!(!oracle::forward_pair_residue(3, 0, (0, Some(0)), 1));
        assert!(!oracle::forward_pair_residue(3, 0, (2, None), 1));
        assert!(!oracle::row_scan_pair(None, next, row, pair, (next, Some((1, 6)))));
        assert!(!oracle::page_scan_pair(None, next, row, pair, (next, Some(row)), true));
        assert!(!oracle::edit_scan_pair(None, Some(2), 1, keys, keys, 2, false));
        assert!(oracle::mirrored_row_pair(pair, (next, Some(row))));
        assert!(!oracle::mirrored_row_pair(pair, (next, Some((1, 6)))));
        assert!(!oracle::mirrored_member_pair(keys, keys));
        assert!(!oracle::mirrored_threshold_pair((None, None), (None, None)));
        assert!(!oracle::mirrored_instant_pair((Some(1), Some(1)), (Some(1), Some(1))));
        assert!(!oracle::adjacent_back_residue(0, 0, true));
        assert!(!oracle::adjacency_residue(1, 0, 0));
        assert!(!oracle::adjacency_residue(3, 0, 0));
        assert!(oracle::row_adjacency(next, Some((3, 9)), row, pair));
        assert!(!oracle::row_adjacency(None, next, (1, 6), pair));
        assert!(!oracle::member_adjacency(Some(2), Some(3), 1, (Some(1), Some(3))));
        assert!(!oracle::threshold_adjacency(None, Some(2), 1, (Some(1), Some(2)), 2));
        assert!(oracle::instant_adjacency(None, Some(2), 1, (Some(1), Some(2)), 2));
        assert!(!oracle::page_adjacency(None, next, row, pair, true));
        assert!(!oracle::odd_adjacency(None, Some(2), 1, pair));
        assert!(!oracle::drain_adjacency(None, Some(2), 1, keys, 1));
        assert!(!oracle::transfer_adjacency(None, Some(2), 1, keys, (Some(1), None)));
        assert!(!oracle::edit_adjacency(None, Some(2), 1, keys, 2, true));
        assert!(!oracle::fork_adjacency(None, next, row, pair, next));
        assert!(!oracle::write_adjacency(None, next, row, pair, (2, 9)));
        assert!(!oracle::detached_adjacency(None, next, row, pair, 2));
    }

    #[test]
    fn list_lookup_keeps_the_first_hit_and_range_search_takes_the_least_pair() {
        let mut low = None;
        let first = Some((4, 9));
        assert!(!oracle::floor_reverse_step(&mut low, first, (1, 6), 4, Some(6), (2, 0, 0)));
        assert!(!oracle::floor_reverse_step(&mut low, first, (1, 6), 4, Some(6), (2, 1, 0)));
        assert_eq!(low, None);
        assert!(oracle::floor_reverse_step(&mut low, first, (2, 7), 4, Some(7), (2, 0, 1)));
        assert_eq!(low, Some((2, 7)));
        assert!(!oracle::floor_reverse_step(&mut low, first, (3, 8), 4, Some(8), (2, 1, 0)));
        assert_eq!(low, Some((2, 7)));
        assert!(oracle::floor_reverse_step(&mut low, first, (1, 6), 4, Some(6), (2, 1, 0)));
        assert_eq!(low, Some((1, 6)));
        assert!(oracle::floor_descent(Some((3, 8)), (2, 7), 3, Some(7)));
        assert!(!oracle::floor_descent(Some((3, 8)), (2, 7), 2, Some(7)));
        assert!(!oracle::floor_minimum(2, 2, Some((2, 7)), Some((2, 7))));
        assert!(!oracle::before_floor(2, 2, Some((2, 7)), Some((2, 8))));
        assert!(!oracle::ranked_singleton(1, Some((2, 7)), Some((2, 7)), 0, 1));
        assert!(!oracle::clip_extent(None, None, None, 1, 0));
        assert!(!oracle::split_first(1, 0, 1, None, None, Some((1, 7))));
        assert!(!oracle::duplicate_cut_stability(None, None, (None, None), Some(9), Some(9)));
        assert!(!oracle::duplicate_filter((1, 7), 7));
        assert!(!oracle::duplicate_ends(Some(9), Some((7, 9)), Some((7, 9)), Some((7, 5)), None));
        assert!(!oracle::mirrored_boundary(2, 1, Some(1), Some(2), (Some(2), Some(2))));
        assert!(!oracle::page_remainders(4, 3, 3, Some((1, 0)), Some((4, 0))));
        assert!(!oracle::cursor_interior(2, 1, 0, 1));
        assert!(!oracle::page_after_three(4, 2, true));
        assert!(!oracle::duplicate_compaction(4, 3, 3, true));
        let outside = oracle::invalid_map_slot(&[(1, 2), (24, 4)]);
        assert!(!oracle::map_reverse_position(&[(1, 2), (3, 4)], 0, Some((1, 2))));
        assert!(!oracle::page_split_size(2, 1, 2, true, true));
        assert!(!oracle::page_resume_size(2, 2, true));
        assert!(!oracle::page_clip_size(true, 1, 1));
        assert!(!oracle::cursor_balance(usize::MAX, usize::MAX, 1, 1));
        assert!(!oracle::reverse_neighbor(2, 0, Some(1), Some(1)));
        assert!(!oracle::singleton_position(7, 0, 0, Some(7), None));
        assert!(!oracle::page_distance(Some(u32::MAX - 2), Some(u32::MAX)));
        assert!(!oracle::refused_duplicate(4, 4, true, Some(9), Some(4)));
        assert!(!oracle::interval_edges(1, 3, Some(1), Some(3)));
        assert!(!oracle::snapshot_take(u32::MAX, Some(9), None, 1));
        assert!(!oracle::detached_neighbors(2, 0, 1, None, Some(2)));
        assert!(!oracle::split_seam(None, Some((1, 2)), None, None));
        assert!(!oracle::alias_position(1, 0, 1, Some(2), Some(2)));
        assert!(!oracle::map_model(&[(1, 2), (1, 3)], 2));
        let rows = [(1, 2), (3, 4)];
        assert_eq!(oracle::copy_row((&1, &2)), (1, 2));
        assert_eq!(oracle::row_key(Some((1, 2))), Some(1));
        assert!(!oracle::page_member((1, 2), None, Some(1), true));
        assert!(!oracle::page_at(&rows, usize::MAX, Some((1, 2))));
        assert!(!oracle::page_prefix(&rows, [Some((1, 2)), Some((3, 4)), None, Some((3, 4))]));
        assert!(!oracle::page_tail(&rows, Some((1, 2))));
        assert!(!oracle::parity_counts(3, 1, 2, true, 2));
        assert!(!oracle::parity_counts(usize::MAX, usize::MAX, 1, true, usize::MAX));
        assert!(!oracle::neighbor_keys(Some(1), Some(1), true));
        assert!(!oracle::neighbor_keys(None, Some(1), false));
        assert!(!oracle::singleton_ranks(true, usize::MAX, 0));
        assert!(!oracle::rank_window(7, Some(7), Some(9), false));
        assert!(!oracle::skip_gap(usize::MAX, usize::MAX, None, Some(0)));
        assert!(!oracle::interval_ranks(usize::MAX, 0, 1));
        assert!(!oracle::union_parts(usize::MAX, 0, 1, 0));
        assert!(!oracle::edit_extent(usize::MAX, 0, None, Some(1)));
        assert!(!oracle::split_neighbors(0, Some(u32::MAX), Some(0)));
        assert!(!oracle::prefix_ends(2, 2, Some(1), Some(1)));
        assert!(!oracle::parity_separation(Some(1), Some(3), Some(4)));
        assert!(!oracle::threshold_exhaustion(4, 3, Some(4), 4));
        assert!(!oracle::write_size(usize::MAX, 0, None));
        assert!(!oracle::fork_extents(2, 1, Some(1), Some(1)));
        assert!(!oracle::instant_rank(0, 1));
        assert!(!oracle::split_at_rank(2, 1, 1, 1, Some(1), 3));
        assert!(!oracle::alias_overwrite(Some(8), Some(9), Some(9), 1));
        assert!(!oracle::tag_siblings(true, true, false, false, 1));
        assert!(!oracle::group_last_fork(true, false, true, 0, 0));
        assert!(!oracle::removal_size(0, usize::MAX, Some(0), 0));
        assert!(!oracle::rejoined_extremes(Some(0), Some(u32::MAX), 2, 0));
        assert!(!oracle::split_count(2, 1, 1, 2));
        assert!(!oracle::reflected_cut(2, 1, Some(3), Some(1)));
        assert!(!oracle::odd_prefix(Some((1, 2)), Some((3, 5)), None));
        assert!(!oracle::rank_partition(usize::MAX, usize::MAX, 0, true));
        assert!(!oracle::page_window(Some(rows[0]), None, Some(rows[1]), None));
        let left = [Some(rows[0]), None, None, None];
        let right = [Some(rows[1]), Some((5, 6)), Some((7, 8)), None];
        assert!(!oracle::joined_fourth(right[1], left, right));
        assert!(oracle::overshoot(3, oracle::walk_consumption(3, usize::MAX)));
        assert!(!oracle::skip_progress(4, 0, 1, 3, 3));
        assert!(!oracle::cut_hints(3, 1, (1, Some(1)), (0, Some(1))));
        assert!(!oracle::tag_delta(usize::MAX, 0, true, true));
        assert!(!oracle::pop_step(0, usize::MAX, Some(1), None, true));
        assert!(!oracle::map_snapshot_check(16, false, 2, 2, true));
        assert!(!oracle::set_snapshot_check(10, false, 2, 2, true));
        assert!(!oracle::map_double_skip(&rows, 1, Some(rows[1]), Some(rows[0])));
        assert!(!oracle::parity_minimum(Some(rows[1]), Some(rows[1]), Some(rows[0])));
        let (held, least, odd) = oracle::lookup_and_minima(&[(7, 8), (7, 5), (7, 2)], 7, Some(6));
        assert!(oracle::duplicate_parity(held, least, odd));
        assert!(!oracle::duplicate_parity(Some(2), least, odd));
        let (held, least, odd) = oracle::lookup_and_minima(&[(7, 2), (7, 8), (7, 5)], 7, Some(6));
        assert!(oracle::duplicate_rotation(held, least, odd));
        assert!(!oracle::duplicate_rotation(held, least, least));
        let repeated = [(1, 2), (1, 2)];
        assert!(!oracle::map_cross(&rows, 1, Some(rows[0]), None));
        assert!(!oracle::cross_count(2, 0, 1, 1));
        assert!(!oracle::map_walk(&rows, &repeated, &repeated));
        assert!(!oracle::map_walk(&rows, &rows, &[(3, 5), (1, 2)]));
        assert!(!oracle::map_walk(&rows, &[(1, 2), (3, 5)], &[(3, 5), (1, 2)]));
        let mut plain = Vec::from(oracle::duplicate_rows());
        assert!(oracle::duplicate_floor(
            oracle::first(&plain, None, None, false), oracle::first(&plain, None, None, true),
        ));
        assert!(!oracle::map_prefix(&rows, 1, Some(rows[1]), Some(rows[0])));
        assert!(!oracle::even_singleton(Some((1, 3)), Some((1, 3))));
        assert!(oracle::duplicate_slots(outside, oracle::invalid_map_slot(&plain)));
        assert!(!oracle::duplicate_slots(outside, Some(0)));
        let (held, empty, filtered) = oracle::lookup_and_minima(&plain, 7, Some(7));
        assert!(oracle::excluded_duplicates(held, empty, filtered));
        assert!(!oracle::excluded_duplicates(held, empty, Some((7, 5))));
        assert!(!oracle::map_remainder(&plain, 0, Some(plain[1]), Some(plain[1])));
        let (lookup, least, odd) = oracle::lookup_and_minima(&plain, 7, Some(1));
        let mut duplicates = plain.iter().copied().filter(|row| oracle::duplicate_filter(*row, 7));
        assert!(oracle::duplicate_ends(lookup, odd, duplicates.next(), duplicates.next_back(), duplicates.next()));
        let mut reversed = plain.clone();
        reversed.reverse();
        let (held, minimum, filtered) = oracle::lookup_and_minima(&reversed, 7, Some(1));
        assert!(oracle::duplicate_reversal(lookup, held, minimum, filtered));
        assert!(oracle::duplicate_cut_stability(least, odd, (minimum, filtered), lookup, held));
        let next = oracle::first(&plain, oracle::resume_key(Some(1), least), Some(7), false);
        let tail = oracle::first(&plain, oracle::resume_key(Some(1), next), Some(7), false);
        assert!(oracle::duplicate_resume(lookup, next, odd));
        assert!(oracle::duplicate_page(least, next, tail));
        assert!(!oracle::duplicate_page(least, next, next));
        assert!(!oracle::third_hit(least, next, next));
        assert!(!oracle::map_after_skip(&rows, 0, Some(rows[0]), Some(rows[0])));
        let (held, even_min, odd_min) = oracle::lookup_and_minima(&[(7, 9), (3, 1), (7, 4), (7, 5)], 7, Some(3));
        assert!(oracle::duplicate_cut(held, even_min, odd_min));
        assert!(!oracle::duplicate_cut(held, even_min, Some((7, 9))));
        assert!(!oracle::map_skip(&rows, 0, Some(rows[0]), Some(rows[0])));
        assert!(!oracle::clipped_second(least, odd, least, odd, odd));
        assert!(oracle::exact_duplicates(lookup, least, odd), "{lookup:?} {least:?} {odd:?}");
        let (swapped, unfiltered, minimum) = oracle::lookup_and_minima(&[(7, 5), (3, 8), (7, 9), (1, 3)], 7, Some(1));
        assert!(oracle::reordered_duplicates(lookup, swapped, odd, minimum));
        assert!(oracle::swapped_minima(unfiltered, minimum));
        assert!(!oracle::swapped_minima(minimum, unfiltered));
        assert!(!oracle::reordered_duplicates(lookup, lookup, odd, minimum));
        assert!(!oracle::filtered_map_hit(true, Some((7, 4)), odd));
        assert!(oracle::duplicate_minima(7, lookup, least, odd));
        assert!(!oracle::duplicate_minima(7, lookup, odd, odd));
        assert!(!oracle::filter_refines(odd, Some((7, 9))));
        assert!(!oracle::agrees_range(Some((7, 9)), Some((7, 5)), Some(1), Some(7), true));
        assert!(!oracle::agrees_range(None, Some((7, 5)), Some(1), Some(7), true));
        assert!(!oracle::hit_agrees_with_lookup(&BTreeMap::from([(7, 9)]), odd));
        assert!(!oracle::exact_duplicates(swapped, least, odd));
        let original = plain.clone();
        oracle::record_insert(&mut plain, 7, Some(9), 4);
        assert!(oracle::refused_duplicate(
            original.len(), plain.len(), plain == original, lookup, oracle::get(&plain, 7),
        ));
        assert!(!oracle::valid_hit(Some((3, 8)), Some(1), Some(7), true));
        assert!(!oracle::valid_hit(Some((1, 3)), Some(1), Some(7), false));
        let replaced = oracle::put(&plain, 7, Some(4));
        assert!(oracle::replacement_rows(&replaced), "{replaced:?}");
        let (updated, minimum, filtered) = oracle::lookup_and_minima(&replaced, 7, Some(3));
        assert!(oracle::duplicate_update(lookup, next, updated, minimum));
        assert!(oracle::replacement_search(updated, minimum, filtered));
        assert!(!oracle::replacement_rows(&original));
        let (lookup, bounded, first) = oracle::erase_and_search(&mut plain, 7, Some(1));
        assert!(oracle::erased_duplicates(plain.len(), lookup, bounded, first));
        assert!(!oracle::erased_duplicates(3, lookup, bounded, first));
        assert!(oracle::retained_rows(&plain));
        let repeated = oracle::put(&plain, 7, None);
        assert!(oracle::duplicate_compaction(
            original.len(), replaced.len(), plain.len(), replaced.starts_with(&plain),
        ));
        assert!(oracle::duplicate_erasure(original.len(), plain.len(), repeated.len(), repeated == plain));
        assert!(!oracle::duplicate_erasure(4, 3, 3, true));
        assert!(!oracle::ordered_cut(2, 1, Some(3), Some(3)));
        assert!(!oracle::resumed_parity(false, Some((3, 2)), Some((1, 1)), Some((3, 2))));
        assert!(!oracle::retained_rows(&[(1, 3), (3, 8)]));
        assert!(!oracle::partition_hits(None, Some((12, 4)), 12));
        assert!(!oracle::joined_hit(odd, least, odd));
        assert!(!oracle::joined_second(odd, None, None, odd, None));
        assert!(!oracle::joined_third(least, [least, None, None], [odd, None, None]));
        assert!(!oracle::third_page_clip(odd, odd, odd, None));
        assert!(!oracle::page_partition(None, None, None, odd, 12));
        assert!(!oracle::range_page(least, odd, None, Some(6), false));
        assert!(!oracle::page_lookup(&BTreeMap::from([(3, 8)]), least, odd));
        assert!(!oracle::meet_in_middle(2, 1, true));
        assert!(!oracle::mirror_map_turn(&rows, 0, Some(rows[0])));
        assert!(!oracle::opposed_keys(2, 0, Some(3), Some(1)));
        assert!(!oracle::walk_hints(3, 1, (2, Some(2)), (0, Some(1))));
        assert!(!oracle::clipped_page(least, least, odd));
        assert!(!oracle::range_progress(odd, odd));
        assert!(!oracle::range_progress(None, least));
        assert_eq!(oracle::resume_key(Some(7), None), Some(7));
        assert!(!oracle::walk_hint(3, 1, (0, Some(1))));
        assert!(!oracle::walk_hint(3, 1, (3, None)));
    }

    #[test]
    fn rejected_cuts_never_open_the_range_and_a_hit_stops_the_scan() {
        assert!(!oracle::threshold_descent(Some(2), 0, 0, 2, 3));
        assert!(!oracle::threshold_minimum(0, 3, 2, Some(0), Some(0)));
        assert!(!oracle::threshold_neighbors(0, 3, 2, Some(2), Some(0)));
        assert!(!oracle::scan_extent(0, 1, Some(1), Some(1)));
        assert!(!oracle::exact_partition(3, 1, Some(2), 1, 3));
        assert!(!oracle::target_cost(2, Some(2), None, 3, 2, 3));
        assert!(!oracle::resumed_scan(3, 2, Some(2), 2, Some(2), 1));
        assert!(!oracle::threshold_cursor(1, 1, 2, Some(2), 0));
        assert!(!oracle::threshold_residue(1, 0, 3, Some(2), 0));
        assert!(!oracle::threshold_at_rank(2, 1, 2, Some(2), Some(3)));
        assert!(!oracle::scan_endpoints(2, Some(1), Some(1)));
        assert!(!oracle::threshold_selection(Some(1), Some(1), 2));
        assert!(!oracle::scan_reverse_start(1, Some(1), Some(1), Some(2)));
        assert!(!oracle::threshold_miss_tail(None, Some(2), Some(2), 2));
        assert!(!oracle::scan_agreement(2, Some(3), Some(3)));
        assert!(!oracle::scan_terminal(3, None, Some(2), Some(3)));
        assert!(!oracle::threshold_partition(4, 1, 2, Some(2), 3));
        assert!(!oracle::scan_exact_suffix(4, 3, false, 1));
        let map = BTreeMap::from(oracle::scan_rows());
        assert!(!oracle::scan_last_rank(i32::MIN, usize::MAX, Some(0)));
        assert!(!oracle::scan_successor(Some(3), None, 4));
        assert_eq!(oracle::checked_visit(0, 4, 0, 2, 20), None);
        assert_eq!(oracle::checked_visit(0, 4, 1, 2, 10), None);
        assert!(!oracle::threshold_observation(0, 4, 2, Some(2), 3));
        assert!(!oracle::trace_payload(2, 10));
        assert_eq!(oracle::next_trace_count(4), None);
        assert_eq!(oracle::threshold_step(0, 1, 1), Some((1, true)));
        assert_eq!(oracle::threshold_step(4, 4, 4), None);
        assert_eq!(oracle::exact_step(0, 4, 1, 2, 20, 1), Some((2, false)));
        assert_eq!(oracle::reject_step(0, 4, 1, 2, 20), Some((2, false)));
        assert_eq!(oracle::reject_step(0, 4, 1, 2, 10), None);
        assert!(!oracle::first_scan_hit(0, 2, Some((&2, &20))));
        assert!(!oracle::first_scan_count(0, 2, 2));
        assert!(!oracle::reject_all_scan(0, 2, None, 1));
        assert!(!oracle::target_visits(0, 4, 2, 4));
        assert!(!oracle::target_hit(0, 4, 2, Some((&3, &30))));
        for case in oracle::trace_cases() {
            let (lo, hi) = oracle::trace_case(case);
            let accepted = std::cell::Cell::new(0usize);
            let first = map.first_where(Some(&lo), Some(&hi), |_, _| {
                accepted.set(oracle::next_trace_count(accepted.get()).unwrap());
                true
            });
            assert!(oracle::first_scan_count(lo, hi, accepted.get()));
            assert!(oracle::first_scan_hit(lo, hi, first));
            let rejected = std::cell::Cell::new(0usize);
            let rejected_last = std::cell::Cell::new(None);
            let miss = map.first_where(Some(&lo), Some(&hi), |key, value| {
                rejected_last.set(Some(*key));
                let (count, stop) = oracle::reject_step(lo, hi, rejected.get(), *key, *value).unwrap();
                rejected.set(count);
                stop
            });
            assert!(oracle::reject_all_scan(lo, hi, miss, rejected.get()));
            let reverse = map.iter().rev().find(|(k, _)| oracle::threshold_candidate(lo, hi, lo, **k));
            assert!(oracle::scan_reverse_start(
                rejected.get(), oracle::hit_key(first), rejected_last.get(), oracle::hit_key(reverse),
            ));
            assert!(oracle::scan_extent(
                accepted.get(), rejected.get(), oracle::hit_key(first), rejected_last.get(),
            ));
            for target in oracle::scan_targets() {
                let lower_probes = std::cell::Cell::new(0usize);
                let lower_last = std::cell::Cell::new(None);
                let threshold = map.first_where(Some(&lo), Some(&hi), |k, _| {
                    lower_last.set(Some(*k));
                    let (count, stop) = oracle::threshold_step(lower_probes.get(), *k, target).unwrap();
                    lower_probes.set(count);
                    stop
                });
                assert!(oracle::threshold_miss_tail(
                    oracle::hit_key(threshold), lower_last.get(), rejected_last.get(), target,
                ));
                assert!(oracle::threshold_payload(threshold, target), "{case} {target}");
                assert!(oracle::scan_frontier(oracle::hit_key(first), oracle::hit_key(threshold), target));
                let below = map.keys().filter(|&&k| oracle::before_threshold(lo, hi, k, target)).count();
                let later = map.keys().filter(|&&k| oracle::after_scan_hit(lo, hi, oracle::hit_key(threshold), k)).count();
                let expected = map.keys().copied().find(|&k| oracle::threshold_candidate(lo, hi, target, k));
                assert!(oracle::threshold_selection(expected, oracle::hit_key(threshold), target));
                let mut span = map.keys().copied().filter(|&k| oracle::threshold_candidate(lo, hi, lo, k));
                let mut back = span.clone();
                let prior = back.nth_back(oracle::suffix_length(rejected.get(), below));
                let mut back = back.rev().peekable();
                assert!(oracle::threshold_neighbors(lo, target, below, prior, back.peek().copied()));
                let mut minimum = None;
                let rest = back.enumerate().inspect(|(offset, entry)| {
                    let current = *entry;
                    let forward = map.keys().filter(|&&k| oracle::before_threshold(lo, hi, k, current)).count();
                    let pair = forward_pair(span.clone(), rejected.get(), forward, std::convert::identity);
                    let backward = reverse_pair(span.clone(), rejected.get(), forward);
                    assert!(oracle::threshold_scan_step(
                        &mut minimum, prior, current, lo, hi, target,
                        (oracle::suffix_length(below, 1), *offset, forward),
                        pair, backward,
                    ));
                }).count();
                assert!(oracle::threshold_minimum(lo, target, below, minimum, span.clone().next()));
                assert!(oracle::threshold_cursor(rejected.get(), below, target, prior, rest));
                let at = span.nth(below);
                assert!(oracle::threshold_at_rank(target, below, rejected.get(), oracle::hit_key(threshold), at));
                assert!(oracle::threshold_residue(rejected.get(), below, target, at, span.count()));
                assert!(oracle::threshold_partition(
                    rejected.get(), below, lower_probes.get(), oracle::hit_key(threshold), later,
                ));
                assert!(oracle::threshold_stop(target, oracle::hit_key(threshold), lower_last.get()));
                assert!(oracle::threshold_exhaustion(
                    rejected.get(), lower_probes.get(), lower_last.get(), hi,
                ), "{case} {target}");
                assert!(oracle::threshold_observation(
                    lo, hi, target, oracle::hit_key(threshold), lower_probes.get(),
                ), "{case} {target}");
                let probes = std::cell::Cell::new(0usize);
                let last = std::cell::Cell::new(None);
                let hit = map.first_where(Some(&lo), Some(&hi), |key, value| {
                    last.set(Some(*key));
                    let (count, stop) = oracle::exact_step(lo, hi, probes.get(), *key, *value, target).unwrap();
                    probes.set(count);
                    stop
                });
                assert!(oracle::target_visits(lo, hi, target, probes.get()));
                assert!(oracle::scan_terminal(rejected.get(), oracle::hit_key(hit), last.get(), rejected_last.get()));
                let above = map.keys().filter(|&&k| oracle::scan_above_target(lo, hi, k, target)).count();
                assert!(oracle::exact_partition(
                    rejected.get(), below, oracle::hit_key(hit), above, probes.get(),
                ), "{case} {target}");
                assert!(oracle::scan_prefix(accepted.get(), lower_probes.get(), probes.get(), rejected.get()));
                assert!(oracle::target_cost(
                    target, oracle::hit_key(threshold), oracle::hit_key(hit),
                    rejected.get(), lower_probes.get(), probes.get(),
                ), "{case} {target}");
                assert!(oracle::target_last(lo, hi, target, last.get()));
                assert!(oracle::target_hit(lo, hi, target, hit));
                assert!(oracle::exact_from_threshold(
                    target, oracle::hit_key(threshold), oracle::hit_key(hit),
                ), "{case} {target}");
                assert!(oracle::scan_stop(probes.get(), last.get(), hit));
                assert!(oracle::scan_last_rank(lo, probes.get(), last.get()));
                assert!(oracle::scan_last_rank(lo, lower_probes.get(), lower_last.get()));
                let cut = oracle::scan_cut(lo, last.get());
                let next = map.first_where(Some(&cut), Some(&hi), |_, _| true);
                assert!(oracle::scan_resume(cut, hi, hit.is_some(), next), "{case} {target}");
                assert!(oracle::scan_successor(oracle::hit_key(hit), oracle::hit_key(next), hi));
                let remaining = std::cell::Cell::new(0usize);
                let tail = map.first_where(Some(&cut), Some(&hi), |key, value| {
                    let (count, stop) = oracle::reject_step(cut, hi, remaining.get(), *key, *value).unwrap();
                    remaining.set(count);
                    stop
                });
                assert!(oracle::scan_tail(cut, hi, tail, remaining.get()));
                assert!(oracle::resumed_scan(
                    rejected.get(), probes.get(), oracle::hit_key(hit), cut, oracle::hit_key(next), remaining.get(),
                ), "{case} {target}");
            }
            let mut opened = 0;
            let visits = std::cell::RefCell::new(Vec::new());
            let got = first_in_bounds(
                bounds(Some(&lo), Some(&hi)),
                |range| {
                    opened = oracle::next_trace_count(opened).unwrap();
                    map.range::<i32, _>(range)
                },
                |key, value| {
                    assert!(oracle::can_visit(&visits.borrow()));
                    assert!(oracle::trace_row(lo, hi, visits.borrow().len(), *key, *value));
                    oracle::trace_visit(&mut visits.borrow_mut(), key, value)
                },
            );
            let visits = visits.into_inner();
            assert!(oracle::trace_length(lo, hi, visits.len()));
            assert!(oracle::trace_start(lo, hi, opened, &visits));
            assert!(oracle::trace_end(lo, hi, got, &visits));
            assert!(oracle::check_trace_case(case, opened, got, &visits),
                "{lo} {hi} {opened} {got:?} {visits:?}");
        }
        let visits = std::cell::RefCell::new(Vec::new());
        let hit = map.first_where(
            Some(&1), Some(&4), |key, value| oracle::trace_visit(&mut visits.borrow_mut(), key, value),
        );
        let visits = visits.into_inner();
        assert!(!oracle::miss_exhausts_range(1, 4, None, &[2, 3]));
        assert!(!oracle::hit_ends_trace(hit, &[2, 3, 4]));
        assert!(oracle::stopped_at_three(hit, &visits), "{hit:?} {visits:?}");
    }

    #[test]
    fn every_endpoint_subset_selects_the_first_eligible_payload() {
        assert!(!oracle::page_descent(Some((2, 7)), (1, 8), None, None, true));
        assert!(!oracle::page_minimum((Some((1, 7)), Some((2, 8)), None), 2, Some((2, 8))));
        assert!(!oracle::page_penultimate((Some((1, 7)), Some((2, 8)), None), 2, Some((1, 8))));
        assert!(!oracle::page_cursor((Some((1, 7)), None, None), Some((1, 7)), 1, None, 1));
        assert!(!oracle::page_head_residue(Some((2, 7)), Some((2, 7)), 1, Some(1), 0));
        assert!(!oracle::eligible_head(Some((2, 7)), Some((2, 7)), 1, 1));
        assert!(!oracle::eligible_tail((Some((1, 7)), None, None), Some((1, 7)), 1, Some(1)));
        assert!(!oracle::page_reverse_order((Some((1, 7)), None, None), (None, Some((1, 7)), None)));
        assert!(!oracle::restored_page(true, (None, None, None), (Some((1, 7)), None, None)));
        assert!(!oracle::page_from_ends((Some((1, 7)), None, None), Some((1, 7)), Some((1, 7)), None, None));
        assert!(!oracle::scan_residue(None, 1, 0, true));
        let hit = Some((1, 7));
        assert!(!oracle::scan_take(hit, 1, Some(1)));
        assert!(!oracle::scan_after_delete((hit, None, None), hit, None));
        assert!(!oracle::scan_after_restore(hit, hit, 1, 1, Some(7)));
        assert!(!oracle::ordered_page_size((None, hit, None), (hit, None, None)));
        assert!(!oracle::slot_order((hit, hit, None)));
        assert!(!oracle::clipped_slot(hit, hit, Some(1), None, true));
        assert!(!oracle::resumed_slots((None, hit, None), (hit, None, None)));
        let page = (Some((0, 3)), hit, None);
        let rows = (Some(3), Some(7), None);
        assert_eq!(oracle::consume_sparse_row(rows, Some((1, 8))), None);
        assert_eq!(oracle::consume_sparse_row(rows, None), None);
        assert!(!oracle::sparse_member_draw(rows, None, None, None, None));
        assert!(!oracle::sparse_cursor(2, (0, 2), rows, (0, Some(1))));
        assert!(!oracle::sparse_member_cursors(2, (0, 2), rows, (0, None), (3, None)));
        assert!(!oracle::mixed_draw_hints(2, 1, (1, None), (0, None)));
        assert!(!oracle::mixed_done::<u32>(None, None, (1, None)));
        assert!(!oracle::mixed_map_pair(&[(0, 3), (1, 7)], 0, page.0, page.0));
        assert!(!oracle::mixed_set_pair(&[0, 1], 0, Some(0), Some(0)));
        assert_eq!(oracle::sparse_advance(page, 0, 2, true), (hit, 0, 1));
        assert_eq!(oracle::sparse_advance(page, 1, 1, false), (None, 1, 1));
        assert!(!oracle::sparse_row_matches(hit, hit, Some((1, 8)), None, None, false));
        assert!(!oracle::sparse_member_matches(hit, hit, Some(1), None));
        assert!(!oracle::sparse_members_done((None, None, None), (None, None), (None, Some(1))));
        let cuts = oracle::slot_cuts();
        for rows in oracle::slot_cases() {
            let model: Vec<_> = oracle::slot_keys().into_iter()
                .filter_map(|key| oracle::ordered_seed(rows, key)).collect();
            let tree: BTreeMap<_, _> = model.iter().copied().collect();
            assert!(oracle::slot_map_state(&tree, rows, tree.len()));
            check_sparse_rows(rows, || tree.iter().map(oracle::copy_row));
            assert_eq!(oracle::read_value(&tree, 2), oracle::slot_value(rows, 2));
            for after in cuts {
                for through in cuts {
                    for odd in [false, true] {
                        let eligible = oracle::eligible_slots(rows, after, through, odd);
                        let expected = oracle::slot_page(eligible);
                        let scan = |map: &BTreeMap<u32, u32>, cut: Option<u32>| {
                            oracle::copy_hit(map.first_where(cut.as_ref(), through.as_ref(), |_, v| {
                                oracle::passes_filter(*v, odd)
                            }))
                        };
                        let first = |cut: Option<u32>| {
                            let visits = std::cell::RefCell::new(Vec::new());
                            let hit = tree.first_where(cut.as_ref(), through.as_ref(), |k, v| {
                                visits.borrow_mut().push((*k, *v));
                                oracle::passes_filter(*v, odd)
                            });
                            let observed = oracle::copy_hit(hit);
                            assert!(oracle::snapshot_scan(&model, cut, through, odd, observed, &visits.into_inner()).0);
                            observed
                        };
                        let one = first(after);
                        let second_cut = oracle::resume_key(after, one);
                        let two = first(second_cut);
                        let third_cut = oracle::resume_key(second_cut, two);
                        let three = first(third_cut);
                        let fourth = first(oracle::resume_key(third_cut, three));
                        let page = (one, two, three);
                        let eligible_rows = tree.iter().filter(|(k, v)| {
                            oracle::page_member((**k, **v), after, through, odd)
                        });
                        let count = eligible_rows.clone().count();
                        let mut head = eligible_rows.clone();
                        assert!(oracle::page_head_residue(one, oracle::copy_hit(head.next()), count, through, head.count()));
                        let mut tail = eligible_rows.clone();
                        let observed = oracle::copy_hit(tail.next_back());
                        let mut tail = tail.rev().peekable();
                        assert!(oracle::page_penultimate(page, count, oracle::copy_hit(tail.peek().copied())));
                        let mut minimum = None;
                        let rest = tail.enumerate().inspect(|(offset, entry)| {
                            let current = oracle::copy_row(*entry);
                            let forward = eligible_rows.clone().take_while(|(k, _)| oracle::rank_prefix(**k, current.0, false)).count();
                            let pair = forward_pair(eligible_rows.clone(), count, forward, oracle::copy_hit);
                            let backward = reverse_pair(eligible_rows.clone().map(oracle::copy_row), count, forward);
                            assert!(oracle::page_scan_step(
                                &mut minimum, observed, current, after, through, odd,
                                (oracle::suffix_length(count, 1), *offset, forward),
                                pair, backward,
                            ));
                        }).count();
                        assert!(oracle::page_minimum(page, count, minimum));
                        assert!(oracle::page_cursor(page, observed, count, after, rest));
                        assert!(oracle::eligible_tail(
                            page, oracle::copy_hit(eligible_rows.clone().next_back()), count, after,
                        ));
                        let mut matching = eligible_rows;
                        assert!(oracle::page_from_ends(
                            page, oracle::copy_hit(matching.next()), oracle::copy_hit(matching.next_back()),
                            oracle::copy_hit(matching.next()), oracle::copy_hit(matching.next_back()),
                        ));
                        assert!(oracle::ordered_page_size(page, eligible));
                        let mut reverse = tree.iter().rev().filter(|(k, v)| {
                            oracle::page_member((**k, **v), after, through, odd)
                        }).map(oracle::copy_row);
                        assert!(oracle::page_reverse_order(page, (reverse.next(), reverse.next(), reverse.next())));
                        assert!(oracle::complete_slot_page(expected, page, fourth),
                            "{rows:?} {after:?} {through:?} {odd} {expected:?} {one:?} {two:?} {three:?} {fourth:?}");
                        let mut edited = tree.clone();
                        let probe = oracle::scan_probe(one);
                        let removed = edited.remove(&probe);
                        assert!(oracle::scan_residue(one, tree.len(), edited.len(), !edited.contains_key(&probe)));
                        assert!(oracle::scan_take(one, probe, removed));
                        assert!(oracle::deleted_page_tail(two, three, scan(&edited, third_cut)));
                        assert!(oracle::scan_after_delete(expected, scan(&edited, after), scan(&edited, second_cut)));
                        let displaced = removed.and_then(|value| edited.insert(probe, value));
                        assert!(oracle::scan_after_restore(one, scan(&edited, after), tree.len(), edited.len(), displaced));
                        assert!(oracle::restored_page(edited == tree, page, (
                            scan(&edited, after), scan(&edited, second_cut), scan(&edited, third_cut),
                        )));
                        let resumed = oracle::eligible_slots(rows, second_cut, through, odd);
                        assert!(oracle::resumed_slots(page, oracle::slot_page(resumed)));
                        for (cut, hit) in [(after, one), (second_cut, two), (third_cut, three)] {
                            assert!(oracle::slot_payload(&tree, hit));
                            let end = oracle::resume_key(through, hit);
                            let clipped = tree.first_where(cut.as_ref(), end.as_ref(), |_, v| oracle::passes_filter(*v, odd));
                            assert!(oracle::clipped_slot(hit, oracle::copy_hit(clipped), cut, through, odd));
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn three_rotations_restore_sparse_rows_and_both_odd_indexes() {
        let all_odd = (Some(7), Some(9), Some(11));
        for mut rows in oracle::slot_cases().into_iter().chain([all_odd]) {
            let mut map = imbl::OrdMap::<u32, u32>::new();
            let (mut local, empty) = oracle::new_group::<u32, BTreeSet<u32>>();
            assert!(empty);
            let (mut shared, empty) = oracle::new_group::<u32, imbl::OrdSet<u32>>();
            assert!(empty);
            for key in oracle::slot_keys() {
                oracle::seed_odd_index(&mut map, &mut local, &mut shared, key, oracle::slot_value(rows, key));
            }
            let original = (map.clone(), local.clone(), shared.clone());
            for _ in 0..3 {
                let saved = (map.clone(), local.clone(), shared.clone());
                let prior = oracle::rotate_rows(&mut map);
                let a = oracle::rotate_members(&mut local);
                let b = oracle::rotate_members(&mut shared);
                assert_eq!(prior, rows);
                assert!(oracle::rotation_record(prior, a, b));
                assert!(oracle::rotation_snapshot(rows, map == saved.0, local == saved.1, shared == saved.2));
                rows = oracle::rotate_slots(rows);
                check_sparse_rows(rows, || map.iter().map(oracle::copy_row));
                check_sparse_members(oracle::odd_slots(rows), &local, &shared);
                let tree: BTreeMap<_, _> = map.iter().map(oracle::copy_row).collect();
                assert!(oracle::slot_map_state(&map, rows, map.len()));
                assert!(oracle::rotation_empty(&local, rows));
                assert!(oracle::rotation_empty(&shared, rows));
                for key in [0, 1, 2, u32::MAX] {
                    assert!(oracle::rotated_read(&tree, &saved.0, key));
                    assert!(oracle::indexed_probe(&map, &local, key, oracle::slot_value(rows, key), shared.contains(&key)));
                }
                for after in oracle::slot_cuts() {
                    for through in oracle::slot_cuts() {
                        let page = oracle::slot_page(oracle::eligible_slots(rows, after, through, true));
                        let scan = |cut: Option<u32>| oracle::copy_hit(tree.first_where(
                            cut.as_ref(), through.as_ref(), |k, _| local.holds(k),
                        ));
                        let first = scan(after);
                        let next = oracle::rotation_cursor(after, first);
                        let second = scan(next);
                        let third = scan(oracle::rotation_cursor(next, second));
                        assert!(oracle::rotation_page(page, first, second, third));
                        let mut keys = shared.iter().copied().filter(|k| oracle::in_range(*k, after, through));
                        assert!(oracle::rotation_back(page, keys.clone().next_back()));
                        assert!(oracle::rotation_front(page, keys.next(), keys.next()));
                    }
                }
            }
            assert_eq!((map, local, shared), original);
        }
    }

    #[test]
    fn swapping_rows_permutes_the_odd_index_and_reverses_exactly() {
        assert!(!oracle::odd_descent(Some(1), 1, Some(7)));
        assert!(!oracle::odd_descent(Some(2), 1, None));
        assert!(!oracle::odd_minimum(2, 0, Some(1), Some((1, 8))));
        assert!(!oracle::odd_neighbors(2, 0, Some((2, 7)), Some(1), Some(0)));
        assert!(!oracle::odd_cursor(1, 0, Some((1, 8)), Some(1), 0));
        assert!(!oracle::member_rank_residue(1, 0, Some((1, 7)), Some(1), Some(2), 0));
        assert!(!oracle::swap_displaced((Some(7), None), (Some(7), None), (false, true), (false, true)));
        assert!(!oracle::swap_snapshot((Some(7), Some(9)), false, false, false));
        assert!(!oracle::swap_sizes((2, 1), (2, 1), 2));
        assert!(!oracle::swap_ceiling(1, Some(8), None, Some(1)));
        assert!(!oracle::swap_rank(Some((1, 8)), Some(1), Some(1)));
        assert!(!oracle::swap_restored((None, Some(7)), (None, Some(7)), (true, true, true)));
        for rows in oracle::slot_cases() {
            let mut saved = imbl::OrdMap::<u32, u32>::new();
            let mut members = BTreeSet::<u32>::new();
            let (mut index, empty) = oracle::new_group::<u32, imbl::OrdSet<u32>>();
            assert!(empty);
            for key in oracle::slot_keys() {
                let value = oracle::slot_value(rows, key);
                oracle::seed_odd_index(&mut saved, &mut members, &mut index, key, value);
            }
            for left in oracle::slot_keys() {
                for right in oracle::slot_keys() {
                    let (mut map, mut local, mut shared) = (saved.clone(), members.clone(), index.clone());
                    let prior = oracle::swap_rows(&mut map, left, right);
                    let a = oracle::swap_members(&mut local, left, right);
                    let b = oracle::swap_members(&mut shared, left, right);
                    let expected = (oracle::slot_value(rows, left), oracle::slot_value(rows, right));
                    assert!(oracle::swap_displaced(expected, prior, a, b));
                    let swapped = oracle::sparse_swapped(rows, left, right);
                    check_sparse_rows(swapped, || map.iter().map(oracle::copy_row));
                    check_sparse_members(oracle::odd_slots(swapped), &local, &shared);
                    assert!(oracle::swap_snapshot(prior, map == saved, local == members, shared == index));
                    assert!(oracle::swap_sizes((saved.len(), index.len()), (map.len(), local.len()), shared.len()));
                    assert!(oracle::index_extent(&local, &shared, (local.len(), shared.len()), members.len()));
                    let tree: BTreeMap<_, _> = map.iter().map(oracle::copy_row).collect();
                    for (rank, key) in oracle::slot_keys().into_iter().enumerate() {
                        let value = oracle::slot_value(rows, oracle::swap_key(key, left, right));
                        assert!(oracle::swap_lookup(&tree, &saved, key, left, right));
                        assert!(oracle::indexed_probe(&map, &local, key, value, shared.contains(&key)));
                        let after = oracle::singleton_start(key);
                        let hit = tree.first_where(after.as_ref(), Some(&key), |k, _| local.holds(k));
                        assert!(oracle::swap_ceiling(
                            key, value, oracle::copy_hit(hit), shared.iter().nth(local.range(..key).count()).copied(),
                        ));
                        let mut reverse = shared.iter();
                        let odd = tree.iter().filter(|(_, v)| oracle::index_member(**v)).nth_back(rank);
                        let observed = reverse.nth_back(rank).copied();
                        let mut reverse = reverse.rev().peekable();
                        assert!(oracle::odd_neighbors(
                            local.len(), rank, oracle::copy_hit(odd), reverse.peek().copied().copied(),
                            local.iter().rev().skip(rank).nth(1).copied(),
                        ));
                        let mut minimum = None;
                        let rest = reverse.enumerate().inspect(|(offset, entry)| {
                            let current = **entry;
                            let forward = local.range(..current).count();
                            let pair = forward_pair(
                                tree.iter().filter(|(_, v)| oracle::index_member(**v)), local.len(), forward, oracle::copy_hit,
                            );
                            let backward = reverse_pair(tree.iter().filter(|(_, v)| oracle::index_member(**v)).map(oracle::copy_row), local.len(), forward);
                            assert!(oracle::odd_scan_step(
                                &mut minimum, observed, current, tree.get(&current).copied(),
                                (oracle::suffix_length(oracle::suffix_length(local.len(), rank), 1), *offset, forward),
                                pair, backward,
                            ));
                        }).count();
                        assert!(oracle::odd_minimum(
                            local.len(), rank, minimum,
                            oracle::copy_hit(tree.iter().find(|(_, v)| oracle::index_member(**v))),
                        ));
                        assert!(oracle::odd_cursor(
                            local.len(), rank, oracle::copy_hit(odd), observed, rest,
                        ));
                        let row = tree.iter().filter(|(_, v)| oracle::index_member(**v)).nth(rank);
                        let mut cursor = shared.iter();
                        let member = cursor.nth(rank).copied();
                        let native = local.iter().nth(rank).copied();
                        assert!(oracle::swap_rank(oracle::copy_hit(row), native, member));
                        assert!(oracle::member_rank_residue(
                            local.len(), rank, oracle::copy_hit(row), native, member, cursor.count(),
                        ));
                    }
                    let undo = oracle::swap_rows(&mut map, left, right);
                    let a = oracle::swap_members(&mut local, left, right);
                    let b = oracle::swap_members(&mut shared, left, right);
                    assert!(oracle::swap_displaced((expected.1, expected.0), undo, a, b));
                    assert!(oracle::swap_restored(prior, undo, (map == saved, local == members, shared == index)));
                }
            }
        }
    }

    #[test]
    fn draining_sparse_maps_preserves_collisions_on_replay_and_isolates_snapshots() {
        assert!(!oracle::drain_descent(Some(2), 1, 1, true));
        assert!(!oracle::drain_minimum(1, 2, Some(1), Some(1)));
        assert!(!oracle::drain_neighbors(1, 2, Some(2), Some(1), Some(1)));
        assert!(!oracle::drain_cursor(0, 1, Some((1, 7)), Some((1, 8)), Some(1), 0));
        assert!(!oracle::drained_residue(1, 1, Some(1), Some(1), 0));
        assert!(!oracle::drain_record((Some(7), Some(10)), (Some(7), Some(10)), (None, Some(10))));
        assert!(!oracle::drain_flags((Some(7), Some(10)), (true, true), (true, true)));
        assert!(!oracle::drain_sizes((1, usize::MAX), (0, 0), (true, true)));
        assert!(!oracle::drain_frontier(1, Some((1, 8)), Some((1, 8)), Some(1)));
        for rows in oracle::slot_cases() {
            for shape in oracle::slot_cases() {
                let base = oracle::drain_base(shape);
                let mut source = imbl::OrdMap::<u32, u32>::new();
                let mut target = imbl::OrdMap::<u32, u32>::new();
                let mut local = BTreeSet::<u32>::new();
                let mut received = BTreeSet::<u32>::new();
                let (mut index, empty) = oracle::new_group::<u32, imbl::OrdSet<u32>>();
                let (mut destination, vacant) = oracle::new_group::<u32, imbl::OrdSet<u32>>();
                assert!(empty);
                assert!(vacant);
                for key in oracle::slot_keys() {
                    oracle::seed_transfer(&mut source, &mut local, &mut index, key, oracle::slot_value(rows, key));
                    oracle::seed_transfer(&mut target, &mut received, &mut destination, key, oracle::slot_value(base, key));
                }
                let saved = source.clone();
                let saved_index = index.clone();
                let original: BTreeMap<_, _> = saved.iter().map(oracle::copy_row).collect();
                let original_members = local.clone();
                let prior_target = target.clone();
                let prior_index = destination.clone();
                for key in oracle::slot_keys() {
                    let before = (source.len(), target.len());
                    let record = oracle::drain_row(&mut source, &mut target, key);
                    let flags = oracle::drain_member(&mut local, &mut received, key);
                    let shared = oracle::drain_member(&mut index, &mut destination, key);
                    assert!(oracle::drain_flags(record, flags, shared));
                    assert!(oracle::drain_sizes(before, (source.len(), target.len()), flags));
                    let replay = oracle::drain_row(&mut source, &mut target, key);
                    assert!(oracle::drain_record(
                        (oracle::slot_value(rows, key), oracle::slot_value(base, key)), record, replay,
                    ));
                    assert!(oracle::drain_flags(
                        replay, oracle::drain_member(&mut local, &mut received, key),
                        oracle::drain_member(&mut index, &mut destination, key),
                    ));
                    let remaining = oracle::drain_suffix(rows, key);
                    let merged = oracle::drain_overlay(base, oracle::drain_prefix(rows, key));
                    check_sparse_rows(remaining, || source.iter().map(oracle::copy_row));
                    check_sparse_rows(merged, || target.iter().map(oracle::copy_row));
                    check_sparse_members(remaining, &local, &index);
                    check_sparse_members(merged, &received, &destination);
                    assert!(oracle::slot_map_state(&source, remaining, source.len()));
                    assert!(oracle::slot_map_state(&target, merged, target.len()));
                    assert!(oracle::standard_members(&local, remaining, local.len()));
                    assert!(oracle::standard_members(&received, merged, received.len()));
                    assert!(oracle::drain_empty(&index, source.len(), index.len()));
                    assert!(oracle::drain_empty(&destination, target.len(), destination.len()));
                    let mut cursor = index.iter();
                    let member = cursor.next().copied();
                    let first = oracle::copy_hit(source.iter().next());
                    assert!(oracle::drain_frontier(
                        key, oracle::copy_hit(original.first_where(Some(&key), None, |_, _| true)), first, member,
                    ));
                    let mut reverse = index.iter();
                    let last = original.iter().rev().find(|(k, _)| oracle::rank_prefix(key, **k, false));
                    let observed = reverse.next_back().copied();
                    let mut reverse = reverse.rev().peekable();
                    assert!(oracle::drain_neighbors(
                        key, source.len(), observed, reverse.peek().copied().copied(),
                        oracle::hit_key(source.iter().nth_back(1)),
                    ));
                    let mut minimum = None;
                    let rest = reverse.enumerate().inspect(|(offset, entry)| {
                        let current = **entry;
                        let forward = local.range(..current).count();
                        let pair = forward_pair(source.iter(), source.len(), forward, oracle::hit_key);
                        let backward = reverse_pair(source.iter().map(|(key, _)| *key), source.len(), forward);
                        assert!(oracle::drain_scan_step(
                            &mut minimum, observed, current, key, oracle::slot_present(remaining, current),
                            (oracle::suffix_length(source.len(), 1), *offset, forward),
                            pair, backward,
                        ));
                    }).count();
                    assert!(oracle::drain_minimum(key, source.len(), minimum, member));
                    assert!(oracle::drain_cursor(
                        key, source.len(), oracle::copy_hit(last), oracle::copy_hit(source.iter().next_back()),
                        observed, rest,
                    ));
                    assert!(oracle::drained_residue(key, source.len(), oracle::row_key(first), member, cursor.count()));
                    for probe in oracle::slot_keys() {
                        assert!(oracle::drain_probe(
                            &source, &local, probe, index.contains(&probe), oracle::slot_value(remaining, probe),
                        ));
                        assert!(oracle::drain_probe(
                            &target, &received, probe, destination.contains(&probe), oracle::slot_value(merged, probe),
                        ));
                        assert!(oracle::drain_snapshot(
                            &saved, &original, probe, oracle::slot_value(rows, probe),
                            saved_index.contains(&probe), original_members.holds(&probe),
                        ));
                    }
                    assert!(oracle::slot_map_state(&prior_target, base, prior_target.len()));
                    assert!(oracle::slot_group(base, prior_index.len(), (
                        prior_index.contains(&0), prior_index.contains(&1), prior_index.contains(&u32::MAX),
                    ), EmptyGroup::<u32>::is_none(&prior_index)));
                }
            }
        }
    }

    #[test]
    fn moving_a_row_keeps_both_membership_indexes_in_step() {
        assert!(!oracle::transfer_descent(Some(2), 1, true, false));
        assert!(!oracle::transfer_minimum(2, Some(0), Some(0), Some(1)));
        assert!(!oracle::transfer_neighbors(2, Some(2), Some(1), Some(1), Some(0)));
        assert!(!oracle::transfer_cursor(1, 1, 1, Some((2, 7)), Some(2), 0));
        assert!(!oracle::transfer_effect(1, 1, Some(7), Some(7), (Some(7), None), (false, false)));
        assert!(!oracle::transfer_sizes(usize::MAX, usize::MAX, usize::MAX, true, false));
        assert!(!oracle::transfer_sizes(1, 1, 1, false, true));
        assert!(!oracle::transfer_recovery(Some(7), Some(7), Some(8), Some(7)));
        assert!(!oracle::transfer_reversal((true, false, false), (true, true), (true, true), (true, true)));
        assert!(!oracle::transfer_restored(2, (2, 1, 2), (true, true, true)));
        assert!(!oracle::transfer_prefix(0, 1, 0, (true, true, true), 1, 1));
        assert!(!oracle::prefix_maximum(0, Some((1, 7)), Some(1), Some(1)));
        assert!(!oracle::suffix_minimum(1, Some((1, 7)), Some(1), Some(1)));
        assert!(!oracle::transfer_result(true, Some(7), Some(7), (Some(7), Some(7))));
        assert!(!oracle::transfer_flags((Some(7), Some(8)), (true, true, false), (true, true, false)));
        assert!(!oracle::transfer_gap(2, true, true));
        assert!(!oracle::transfer_size(0, usize::MAX, Some(8)));
        assert!(!oracle::transfer_singleton(1, Some(7), Some((0, 7))));
        assert!(!oracle::transfer_rank(Some((1, 7)), Some(1), None));
        assert!(!oracle::transfer_snapshot(false, None, false, false));
        for rows in oracle::slot_cases() {
            let mut original = BTreeMap::<u32, u32>::new();
            let mut saved = imbl::OrdMap::<u32, u32>::new();
            let mut local = BTreeSet::<u32>::new();
            let (mut index, empty) = oracle::new_group::<u32, imbl::OrdSet<u32>>();
            assert!(empty);
            for key in oracle::slot_keys() {
                let value = oracle::slot_value(rows, key);
                original.extend(oracle::ordered_seed(rows, key));
                oracle::seed_transfer(&mut saved, &mut local, &mut index, key, value);
            }
            assert!(!oracle::transfer_index(&saved, &local, 2, None, true));
            for src in oracle::slot_keys() {
                for dst in oracle::slot_keys() {
                    let source = oracle::slot_value(rows, src);
                    let expected = oracle::transfer_slots(rows, src, dst, source);
                    let mut tree = original.clone();
                    let moved = tree.remove(&src);
                    let displaced = moved.and_then(|value| tree.insert(dst, value));
                    let mut map = saved.clone();
                    let mut standard = local.clone();
                    let mut shared = index.clone();
                    let result = oracle::transfer_row(&mut map, src, dst);
                    assert!(oracle::ordered_transfer(rows, src, dst, (moved, displaced), result));
                    let left = oracle::transfer_member(&mut standard, src, dst);
                    let right = oracle::transfer_member(&mut shared, src, dst);
                    check_sparse_rows(expected, || map.iter().map(oracle::copy_row));
                    check_sparse_members(expected, &standard, &shared);
                    assert!(oracle::transfer_effect(
                        src, dst, source, oracle::slot_value(rows, dst), result, (map == saved, shared == index),
                    ));
                    assert!(oracle::transfer_flags(result, left, right));
                    assert!(oracle::transfer_endpoints(&map, &saved, src, dst));
                    assert!(oracle::transfer_sizes(index.len(), standard.len(), shared.len(), right.0, right.1));
                    assert!(oracle::transfer_gap(index.len(), right.0, right.2));
                    assert!(oracle::transfer_size(saved.len(), map.len(), result.1));
                    assert!(oracle::slot_map_state(&tree, expected, tree.len()));
                    assert!(oracle::slot_map_state(&map, expected, map.len()));
                    assert!(oracle::standard_members(&standard, expected, standard.len()));
                    assert!(oracle::slot_group(expected, shared.len(), (
                        shared.contains(&0), shared.contains(&1), shared.contains(&u32::MAX),
                    ), EmptyGroup::<u32>::is_none(&shared)));
                    for (rank, key) in oracle::slot_keys().into_iter().enumerate() {
                        let value = oracle::slot_value(expected, key);
                        assert!(oracle::transfer_frame(&map, &saved, &standard, &local, src, dst, key));
                        assert!(oracle::transfer_index(&map, &standard, key, value, shared.contains(&key)));
                        let through = standard.range(..=key).count();
                        assert!(oracle::transfer_prefix(
                            src, dst, key, right, local.range(..=key).count(), through,
                        ));
                        let mut reverse = shared.iter();
                        let floor = reverse.nth_back(oracle::suffix_length(map.len(), through)).copied();
                        let mut reverse = reverse.rev().peekable();
                        assert!(oracle::transfer_neighbors(
                            through, floor, reverse.peek().copied().copied(),
                            oracle::hit_key(tree.range(..=key).nth_back(1)), standard.range(..=key).nth_back(1).copied(),
                        ));
                        let mut minimum = None;
                        let rest = reverse.enumerate().inspect(|(offset, entry)| {
                            let current = **entry;
                            let forward = standard.range(..current).count();
                            let mut set = standard.iter();
                            let members = (set.nth(forward).copied(), set.next().copied());
                            let pair = forward_pair(tree.iter(), tree.len(), forward, oracle::hit_key);
                            let backward = reverse_pair(tree.iter().map(|(key, _)| *key), tree.len(), forward);
                            assert!(oracle::transfer_scan_step(
                                &mut minimum, floor, current, tree.contains_key(&current), standard.contains(&current),
                                (oracle::suffix_length(through, 1), *offset, forward),
                                pair, backward, members,
                            ));
                        }).count();
                        assert!(oracle::transfer_minimum(
                            through, minimum, oracle::hit_key(tree.iter().next()), standard.first().copied(),
                        ));
                        assert!(oracle::transfer_cursor(
                            key, map.len(), through, oracle::copy_hit(tree.range(..=key).next_back()), floor, rest,
                        ));
                        assert!(oracle::prefix_maximum(
                            key, oracle::copy_hit(tree.range(..=key).next_back()),
                            standard.range(..=key).next_back().copied(), shared.iter().take(through).last().copied(),
                        ));
                        assert!(oracle::suffix_minimum(
                            key, oracle::copy_hit(map.iter().nth(through)), standard.iter().nth(through).copied(),
                            shared.iter().nth(through).copied(),
                        ));
                        let after = oracle::singleton_start(key);
                        let hit = tree.first_where(after.as_ref(), Some(&key), |_, _| true);
                        assert!(oracle::transfer_singleton(key, value, oracle::copy_hit(hit)));
                        let mut cursor = shared.iter();
                        assert!(oracle::member_rank_residue(
                            map.len(), rank, oracle::copy_hit(map.iter().nth(rank)), standard.iter().nth(rank).copied(),
                            cursor.nth(rank).copied(), cursor.count(),
                        ));
                    }
                    let recovered = oracle::undo_transfer(&mut map, src, dst, result);
                    let a = oracle::undo_member_move(&mut standard, src, dst, left.0, left.1);
                    let b = oracle::undo_member_move(&mut shared, src, dst, right.0, right.1);
                    assert!(oracle::transfer_restored(
                        saved.len(), (map.len(), standard.len(), shared.len()),
                        (map == saved, standard == local, shared == index),
                    ));
                    let replay = oracle::temporary_transfer(&mut map, src, dst);
                    let flags = oracle::temporary_member_move(&mut shared, src, dst);
                    assert!(oracle::transfer_recovery(source, result.0, recovered, replay));
                    assert!(oracle::transfer_reversal(right, a, b, flags));
                    assert!(oracle::transfer_restored(
                        saved.len(), (map.len(), standard.len(), shared.len()),
                        (map == saved, standard == local, shared == index),
                    ));
                    assert!(oracle::slot_map_state(&saved, rows, saved.len()));
                    assert!(oracle::slot_group(rows, index.len(), (
                        index.contains(&0), index.contains(&1), index.contains(&u32::MAX),
                    ), EmptyGroup::<u32>::is_none(&index)));
                }
            }
        }
    }

    #[test]
    fn persistent_map_edits_preserve_every_other_endpoint_and_the_saved_map() {
        assert!(!oracle::fork_at_cut(1, 1, 1, 0, Some(0), Some(0), Some(0)));
        assert!(!oracle::fork_effect(1, 1, 1, 1, false, None, Some(0)));
        assert!(!oracle::fork_removals(1, 1, 0, None, None, Some(0), (None, None)));
        assert!(!oracle::fork_descent(Some((2, 7)), (1, 8), Some(8), Some(7)));
        assert!(!oracle::fork_minimum(2, 1, Some((1, 7)), Some((1, 8))));
        assert!(!oracle::fork_neighbor(2, 1, Some((1, 7)), Some((1, 8))));
        assert!(!oracle::fork_cursor(1, 1, 0, 0, Some((1, 1)), 0));
        assert!(!oracle::fork_residue(1, 2, 0, Some((1, 0)), 1, 0));
        assert!(!oracle::fork_prefix(1, 1, 0, 0));
        assert!(!oracle::fork_predecessor(1, Some((0, 7)), Some((0, 8))));
        assert!(!oracle::fork_successor(1, Some((1, 7)), Some((1, 7))));
        assert!(!oracle::fork_reunion(true, true, None, Some(0)));
        assert!(!oracle::map_rollback(true, Some(1), Some(2), (1, 1)));
        assert!(!oracle::fork_extrema(1, Some((0, 7)), Some((1, 0)), Some((0, 8)), Some((0, 7))));
        assert!(!oracle::fork_sizes(true, usize::MAX, usize::MAX));
        assert!(!oracle::fork_payload(true, 0, Some(0), Some(0)));
        assert!(!oracle::restored_map(None, 7, (Some(7), None), (None, None, None), (0, 0, 1)));
        assert!(!oracle::fork_cardinality(1, 1, 1, Some(7)));
        for rows in oracle::slot_cases() {
            let mut saved = imbl::OrdMap::<u32, u32>::new();
            for key in oracle::slot_keys() {
                oracle::seed_row(&mut saved, key, oracle::slot_value(rows, key));
            }
            for key in oracle::slot_keys() {
                let mut live = saved.clone();
                let written_back = oracle::temporary_write(&mut live, key, u32::MAX);
                let restored_size = live.len();
                assert!(oracle::map_rollback(
                    live == saved, oracle::slot_value(rows, key), live.get(&key).copied(), (saved.len(), live.len()),
                ));
                let taken_back = oracle::temporary_take(&mut live, key);
                assert!(oracle::restored_map(
                    oracle::slot_value(rows, key), u32::MAX, written_back, taken_back,
                    (saved.len(), restored_size, live.len()),
                ));
                assert!(oracle::map_rollback(
                    live == saved, oracle::slot_value(rows, key), live.get(&key).copied(), (saved.len(), live.len()),
                ));
                let mut written = saved.clone();
                let mut taken = saved.clone();
                let (filled, cleared) = oracle::slot_forks(rows, key, 0);
                assert!(oracle::write_slots(&mut written, key, 0, filled));
                let removal = oracle::take_slots(&mut taken, key, cleared);
                assert!(oracle::fork_extrema(
                    key, oracle::copy_hit(written.iter().next()), oracle::copy_hit(written.iter().next_back()),
                    oracle::copy_hit(taken.iter().next()), oracle::copy_hit(taken.iter().next_back()),
                ));
                assert!(oracle::slot_take_result(rows, key, removal));
                assert!(oracle::fork_cardinality(saved.len(), written.len(), taken.len(), removal.0));
                assert!(oracle::slot_map_state(&written, filled, written.len()));
                assert!(oracle::slot_map_state(&taken, cleared, taken.len()));
                check_sparse_rows(filled, || written.iter().map(oracle::copy_row));
                check_sparse_rows(cleared, || taken.iter().map(oracle::copy_row));
                let below = taken.iter().take_while(|(k, _)| oracle::rank_prefix(**k, key, false)).count();
                assert!(oracle::fork_predecessor(
                    key, oracle::copy_hit(written.iter().take(below).last()), oracle::copy_hit(taken.iter().take(below).last()),
                ));
                let mut cursor = written.iter();
                let inserted = oracle::copy_hit(cursor.nth(below));
                let above = taken.iter().skip(below).count();
                let mut reverse = written.iter();
                let observed = oracle::copy_hit(reverse.nth_back(above));
                let mut reverse = reverse.rev().peekable();
                assert!(oracle::fork_neighbor(
                    key, below, oracle::copy_hit(reverse.peek().copied()), oracle::copy_hit(taken.iter().take(below).last()),
                ));
                let mut minimum = None;
                let rest = reverse.enumerate().inspect(|(offset, entry)| {
                    let current = oracle::copy_row(*entry);
                    let forward = taken.iter().take_while(|(k, _)| oracle::rank_prefix(**k, current.0, false)).count();
                    let mut branch = taken.iter().take(below);
                    assert_eq!(oracle::copy_hit(branch.nth(forward)), Some(current));
                    let pair = forward_pair(written.iter(), written.len(), forward, oracle::copy_hit);
                    let backward = reverse_pair(written.iter().map(oracle::copy_row), written.len(), forward);
                    assert!(oracle::fork_scan_step(
                        &mut minimum, observed, current, saved.get(&current.0).copied(), taken.get(&current.0).copied(),
                        (below, *offset, forward),
                        pair, backward, oracle::copy_hit(branch.next()),
                    ));
                }).count();
                assert!(oracle::fork_minimum(
                    key, below, minimum, oracle::copy_hit(taken.iter().take(below).next()),
                ));
                assert!(oracle::fork_cursor(
                    key, written.len(), above, below, observed, rest,
                ));
                assert!(oracle::fork_residue(
                    key, written.len(), below, inserted, cursor.count(), above,
                ));
                assert!(oracle::fork_successor(
                    key, oracle::copy_hit(written.iter().skip(below).nth(1)), oracle::copy_hit(taken.iter().nth(below)),
                ));
                for other in oracle::slot_keys() {
                    assert!(oracle::fork_at_cut(
                        key, other, written.iter().take_while(|(k, _)| oracle::rank_prefix(**k, other, true)).count(),
                        taken.iter().take_while(|(k, _)| oracle::rank_prefix(**k, other, true)).count(),
                        written.get(&other).copied(), taken.get(&other).copied(), saved.get(&other).copied(),
                    ));
                    let mut put_first = saved.clone();
                    let mut take_first = saved.clone();
                    let left = oracle::write_then_take(&mut put_first, key, other, 0);
                    let right = oracle::take_then_write(&mut take_first, key, other, 0);
                    assert!(oracle::fork_effect(
                        key, other, put_first.len(), take_first.len(), put_first == take_first,
                        put_first.get(&other).copied(), take_first.get(&other).copied(),
                    ));
                    assert!(oracle::fork_removals(
                        key, other, 0, oracle::slot_value(rows, other),
                        put_first.get(&key).copied(), take_first.get(&key).copied(), (left, right),
                    ));
                    assert!(oracle::map_edit_order(
                        key, other, oracle::read_slots(&put_first), oracle::read_slots(&take_first),
                    ));
                    assert!(oracle::slot_map_state(
                        &put_first, oracle::slots_after_take(rows, key, other, 0), put_first.len(),
                    ));
                    assert!(oracle::slot_map_state(
                        &take_first, oracle::slots_after_write(rows, key, other, 0), take_first.len(),
                    ));
                }
                assert!(oracle::slot_map_state(&saved, rows, saved.len()));
            }
        }
    }

    #[test]
    fn endpoint_set_edits_agree_on_membership_change_and_emptiness() {
        assert!(!oracle::paired_effect((1, false), (1, true), false, true, true));
        assert!(!oracle::edit_descent(Some(2), 1, 2, false, true));
        assert!(!oracle::edit_minimum(2, 2, Some(0), Some(0), Some(1)));
        assert!(!oracle::edit_neighbors(2, true, 2, Some(2), Some(1), Some(1)));
        assert!(!oracle::edit_cursor(1, true, 1, 1, Some(1), 0));
        assert!(!oracle::edited_set_residue(1, true, 1, 0, Some(1), 0));
        assert!(!oracle::member_prefix(1, 0, false, false, 0, 1));
        assert!(!oracle::paired_set_frame(1, (1, false), (1, true), false, (true, true)));
        assert!(!oracle::set_rollback(false, false, (true, false), (true, false)));
        assert!(!oracle::slot_set_ends((None, Some(8), Some(9)), Some(1), Some(1), None));
        assert!(!oracle::paired_presence(true, false, true, true, true));
        for key in oracle::slot_keys() {
            let (standard, left) = oracle::singleton_cycle::<BTreeSet<u32>>(key);
            let (shared, right) = oracle::singleton_cycle::<imbl::OrdSet<u32>>(key);
            assert!(oracle::cycle_result(left, right, (standard.is_empty(), shared.is_empty())), "{key} {left:?} {right:?}");
        }
        assert!(!oracle::restored_members(true, (false, false), (true, false)));
        assert!(!oracle::restored_set(&BTreeSet::<u32>::new(), 0, true, true));
        assert!(!oracle::member_transition(true, true, (1, 2), (true, true), (true, true)));
        assert!(!oracle::reversed_changes((1, false), (1, true), (true, true), (true, true)));
        assert!(!oracle::set_edit_order((1, false), (1, true), true));
        for rows in oracle::slot_cases() {
            let mut tree = BTreeSet::<u32>::new();
            let (mut saved, empty) = oracle::new_group::<u32, imbl::OrdSet<u32>>();
            assert!(oracle::fresh_slots(saved.len(), empty, (
                saved.contains(&0), saved.contains(&1), saved.contains(&u32::MAX),
            )));
            for key in oracle::slot_keys() {
                let value = oracle::slot_value(rows, key);
                oracle::seed_member(&mut tree, key, value);
                oracle::seed_member(&mut saved, key, value);
            }
            let mut cursor = saved.iter().copied();
            assert!(oracle::slot_set_ends(rows, cursor.next(), cursor.next_back(), cursor.next()));
            for key in oracle::slot_keys() {
                let present = oracle::slot_present(rows, key);
                let mut local = tree.clone();
                let mut persistent = saved.clone();
                let entered = oracle::temporary_enter(&mut local, key);
                let shared_entered = oracle::temporary_enter(&mut persistent, key);
                assert!(oracle::set_rollback(present, false, entered, shared_entered));
                assert_eq!(local, tree);
                assert_eq!(persistent, saved);
                let left = oracle::temporary_leave(&mut local, key);
                let shared_left = oracle::temporary_leave(&mut persistent, key);
                assert!(oracle::set_rollback(present, true, left, shared_left));
                assert!(oracle::restored_set_edges(
                    (local.first().copied(), local.last().copied()),
                    (persistent.iter().next().copied(), persistent.iter().next_back().copied()), tree.is_empty(),
                ));
                assert!(oracle::restored_members(present, entered, left));
                assert!(oracle::restored_set(&local, key, present, tree.is_empty()));
                assert_eq!(local, tree);
                assert_eq!(persistent, saved);
                for removing in [false, true] {
                    let mut standard = tree.clone();
                    let mut shared = saved.clone();
                    let (expected, changed) = oracle::slot_member_plan(rows, key, removing);
                    let size = oracle::slot_count(expected);
                    let left = oracle::edit_slot_member(&mut standard, key, removing, size);
                    let right = oracle::edit_slot_member(&mut shared, key, removing, size);
                    assert!(oracle::member_transition(
                        removing, changed, (saved.len(), shared.len()), left, right,
                    ));
                    assert!(oracle::standard_members(&standard, expected, standard.len()));
                    assert!(oracle::slot_group(expected, shared.len(), (
                        shared.contains(&0), shared.contains(&1), shared.contains(&u32::MAX),
                    ), EmptyGroup::<u32>::is_none(&shared)));
                    let below = tree.range(..key).count();
                    let mut cursor = shared.iter();
                    let through = standard.range(..=key).count();
                    let mut reverse = shared.iter();
                    let floor = reverse.nth_back(oracle::suffix_length(size, through)).copied();
                    let mut reverse = reverse.rev().peekable();
                    assert!(oracle::edit_neighbors(
                        key, removing, through, floor, reverse.peek().copied().copied(), standard.range(..=key).nth_back(1).copied(),
                    ));
                    let mut minimum = None;
                    let rest = reverse.enumerate().inspect(|(offset, entry)| {
                        let current = **entry;
                        let forward = standard.range(..current).count();
                        let pair = forward_pair(standard.iter(), standard.len(), forward, |item| item.copied());
                        let backward = reverse_pair(standard.iter().copied(), standard.len(), forward);
                        assert!(oracle::edit_scan_step(
                            &mut minimum, floor, current, key, tree.contains(&current), standard.contains(&current),
                            (oracle::suffix_length(through, 1), *offset, forward),
                            pair, backward, removing,
                        ));
                    }).count();
                    assert!(oracle::edit_minimum(
                        key, through, minimum, standard.first().copied(), tree.first().copied(),
                    ));
                    assert!(oracle::edit_cursor(key, removing, size, through, floor, rest));
                    assert!(oracle::edited_set_residue(
                        key, removing, size, below, cursor.nth(below).copied(), cursor.count(),
                    ));
                    for other in oracle::slot_keys() {
                        assert!(oracle::member_prefix(
                            key, other, present, removing, tree.range(..=other).count(), standard.range(..=other).count(),
                        ));
                        for clearing in [false, true] {
                            let first = (key, removing);
                            let second = (other, clearing);
                            let changes = oracle::slot_changes(rows, first, second);
                            let (final_rows, _) = oracle::slot_member_plan(expected, other, clearing);
                            let mut both = tree.clone();
                            let mut fork = saved.clone();
                            let forward = oracle::paired_membership(&mut both, first, second);
                            let shared_changes = oracle::paired_membership(&mut fork, first, second);
                            assert!(oracle::paired_set_result(changes, forward, shared_changes));
                            assert!(oracle::paired_set_frame(
                                key, first, second, tree.contains(&key), (both.contains(&key), fork.contains(&key)),
                            ));
                            assert!(oracle::paired_set_frame(
                                2, first, second, tree.contains(&2), (both.contains(&2), fork.contains(&2)),
                            ));
                            let mut reversed = tree.clone();
                            let reverse = oracle::paired_membership(&mut reversed, second, first);
                            assert!(oracle::paired_effect(
                                first, second, both.contains(&key), reversed.contains(&key), both == reversed,
                            ));
                            assert!(oracle::reversed_changes(first, second, forward, reverse));
                            assert!(oracle::standard_members(&both, final_rows, both.len()));
                            check_sparse_members(final_rows, &both, &fork);
                            assert!(oracle::slot_group(final_rows, fork.len(), (
                                fork.contains(&0), fork.contains(&1), fork.contains(&u32::MAX),
                            ), EmptyGroup::<u32>::is_none(&fork)));
                        }
                    }
                    assert!(oracle::slot_group(rows, saved.len(), (
                        saved.contains(&0), saved.contains(&1), saved.contains(&u32::MAX),
                    ), EmptyGroup::<u32>::is_none(&saved)));
                }
            }
        }
    }

    fn check_pair_views(
        before: oracle::Slots, rows: oracle::Slots,
        (tree, local): (&BTreeMap<u32, u32>, &BTreeSet<u32>),
        (map, group): (&SharedMap<u32, u32>, &imbl::OrdSet<u32>),
        (original, saved): (&SharedMap<u32, u32>, &imbl::OrdSet<u32>),
    ) {
        assert!(oracle::undo_map_extent(rows, tree, map, (tree.len(), map.len())));
        assert!(oracle::undo_group_extent(rows, local, group, (local.len(), group.len())));
        for probe in [0, 1, 2, u32::MAX] {
            assert!(oracle::paired_views(
                before, rows, probe, (
                    Tables::get(tree, &probe).copied(), Tables::get(map, &probe).copied(),
                    Tables::get(map, &&probe).copied(), Tables::get(original, &&probe).copied(),
                ), (local.holds(&probe), local.holds(&&probe), group.contains(&probe), saved.contains(&probe)),
            ));
        }
        for after in oracle::slot_cuts() {
            for through in oracle::slot_cuts() {
                let visits = std::cell::Cell::new(0usize);
                let hit = tree.first_where(after.as_ref(), through.as_ref(), |_, v| {
                    visits.set(visits.get() + 1);
                    oracle::index_member(*v)
                });
                let inside = |k: &u32| oracle::in_range(*k, after, through);
                let left = local.iter().copied().find(inside);
                let right = group.iter().copied().find(inside);
                let payload = right.and_then(|key| Tables::get(map, &&key).copied());
                assert!(oracle::index_scan_observation(
                    rows, (after, through), oracle::copy_hit(hit), (left, right), payload, visits.get(),
                ));
            }
        }
    }

    fn check_index_pair(
        rows: oracle::Slots, first: oracle::IndexEdit, second: oracle::IndexEdit,
        (original, saved): (&SharedMap<u32, u32>, &imbl::OrdSet<u32>),
    ) {
        let (mut map, mut group) = (original.clone(), saved.clone());
        let mut tree: BTreeMap<_, _> = original.iter().map(|(k, v)| (*k, *v)).collect();
        let mut local: BTreeSet<_> = saved.iter().copied().collect();
        let members = (local.holds(&first.0), local.holds(&second.0));
        let records = oracle::paired_index_edits(&mut map, &mut group, first, second);
        assert!(oracle::pair_receipts(rows, members, first, second, records));
        for ((key, value), record) in [(first, records.0), (second, records.1)] {
            let displaced = match value {
                Some(v) => tree.insert(key, v),
                None => tree.remove(&key),
            };
            let changed = oracle::sync_index(&mut local, key, value);
            assert!(oracle::paired_write(value, record, (displaced, changed), tree.get(&key).copied(), local.holds(&key)));
        }
        let expected = oracle::paired_slots(rows, first, second);
        check_pair_views(rows, expected, (&tree, &local), (&map, &group), (original, saved));
        let (mut reverse, mut reversed_group) = (original.clone(), saved.clone());
        let reversed = oracle::paired_index_edits(&mut reverse, &mut reversed_group, second, first);
        assert!(oracle::pair_receipts(rows, (members.1, members.0), second, first, reversed));
        assert!(oracle::pair_order(first, second, map == reverse, group == reversed_group));
        let replay = oracle::paired_index_edits(&mut map, &mut group, first, second);
        assert!(oracle::pair_replay(first, second, replay));
        check_pair_views(rows, expected, (&tree, &local), (&map, &group), (original, saved));
        oracle::revert_index_pair(&mut map, &mut group, first, second, records);
        let prior_values = (oracle::slot_value(rows, first.0), oracle::slot_value(rows, second.0));
        let restored = |map: &SharedMap<u32, u32>, group: &imbl::OrdSet<u32>, prior, snapshot: &imbl::OrdSet<u32>| {
            oracle::pair_restored(
                prior_values, prior, (Tables::get(map, &&first.0).copied(), Tables::get(map, &&second.0).copied()),
                (group.contains(&first.0), group.contains(&second.0)), map == original, group == snapshot,
            )
        };
        assert!(restored(&map, &group, members, saved));

        let changed = oracle::apply_membership(&mut group, first.0, members.0);
        let inconsistent = group.clone();
        let prior = (group.contains(&first.0), group.contains(&second.0));
        assert!(oracle::disturbed_index(first.0, second.0, members, changed, prior));
        let undone = oracle::index_pair_round_trip(&mut map, &mut group, first, second);
        assert!(oracle::pair_receipts(rows, prior, first, second, undone));
        assert!(restored(&map, &group, prior, &inconsistent));
    }

    #[test]
    fn paired_edits_replay_and_restore_even_an_inconsistent_index() {
        for rows in oracle::slot_cases() {
            let mut original = SharedMap::<u32, u32>::new();
            let mut saved = <imbl::OrdSet<u32> as EmptyGroup<u32>>::none();
            assert!(EmptyGroup::<u32>::is_none(&saved));
            for key in oracle::slot_keys() {
                if let Some(value) = oracle::slot_value(rows, key) {
                    Edited::set(&mut original, &key, value);
                    oracle::sync_index(&mut saved, key, Some(value));
                }
            }
            for a in oracle::slot_keys() {
                for b in oracle::slot_keys() {
                    for x in oracle::index_replacements() {
                        for y in oracle::index_replacements() {
                            check_index_pair(rows, (a, x), (b, y), (&original, &saved));
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn paired_checks_reject_stale_reads_and_lost_changes() {
        let before = (Some(7), None, None);
        let after = (Some(0), None, None);
        let write = (0, Some(0));
        let remove = (0, None);
        assert!(!oracle::pair_map_views(before, after, 0, Some(0), Some(0), Some(7), Some(7)));
        assert!(!oracle::pair_index_views(before, after, 0, true, true, true, true));
        assert!(!oracle::pair_scan(before, None, None, Some((0, 7)), Some(0), Some(0), Some(9)));
        assert!(!oracle::pair_receipts(before, (true, true), write, remove, ((Some(7), true), (Some(7), false))));
        assert!(!oracle::pair_order(write, remove, false, false));
        assert!(!oracle::pair_replay(write, (0, Some(1)), ((Some(1), false), (Some(0), false))));
        let rows = (Some(8), Some(7), Some(9));
        let hit = Some((1, 7));
        let keys = (Some(1), Some(1));
        assert!(oracle::index_scan_observation(rows, (None, None), hit, keys, Some(7), 2));
        assert!(!oracle::index_scan_observation(rows, (None, None), hit, keys, Some(7), 1));
        assert!(!oracle::index_scan_observation(rows, (None, None), hit, keys, Some(7), 3));
        assert!(!oracle::index_scan_observation(rows, (None, Some(0)), None, (None, None), None, 0));
        assert!(!oracle::paired_views(before, after, 0, (Some(0), Some(0), Some(0), Some(7)), (false, false, false, false)));
        assert!(!oracle::paired_write(Some(0), (None, false), (None, false), Some(0), true));
        assert!(!oracle::disturbed_index(0, 0, (false, false), true, (true, false)));
        let values = (Some(7), None);
        let members = (false, false);
        assert!(!oracle::pair_restored(values, members, values, members, true, false));
    }

    fn check_undo_probes(
        rows: oracle::Slots, key: u32, prior: Option<u32>,
        original: (&BTreeMap<u32, u32>, &BTreeSet<u32>),
        ordered: (&BTreeMap<u32, u32>, &BTreeSet<u32>),
        persistent: (&SharedMap<u32, u32>, &imbl::OrdSet<u32>),
    ) {
        let (tree, standard) = ordered;
        let (map, shared) = persistent;
        assert!(oracle::undo_map_extent(rows, tree, map, (tree.len(), map.len())));
        assert!(oracle::undo_group_extent(rows, standard, shared, (standard.len(), shared.len())));
        for probe in [0, 1, 2, u32::MAX] {
            assert!(oracle::undo_map_probe(rows, probe, tree, map));
            assert!(oracle::undo_member_probe(
                rows, probe, standard, shared.contains(&probe), oracle::indexed_lookup(map, standard, probe),
            ));
            assert!(oracle::restored_prefixes(
                rows, key, probe, prior, (original.0.range(..=probe).count(), tree.range(..=probe).count()),
                (original.1.range(..=probe).count(), standard.range(..=probe).count()),
            ));
            for (after, through) in [(None, Some(probe)), (Some(probe), None)] {
                let visits = std::cell::Cell::new(0usize);
                let found = tree.first_where(after.as_ref(), through.as_ref(), |_, v| {
                    visits.set(visits.get() + 1);
                    oracle::index_member(*v)
                });
                let inside = |k: &u32| oracle::in_range(*k, after, through);
                let left = standard.iter().copied().find(inside);
                let right = shared.iter().copied().find(inside);
                let payload = right.and_then(|key| Tables::get(map, &&key).copied());
                assert!(oracle::index_scan_observation(
                    rows, (after, through), oracle::copy_hit(found), (left, right), payload, visits.get(),
                ));
            }
        }
    }

    fn check_guarded_undo(
        rows: oracle::Slots, key: u32, installed: Option<u32>, accepted: bool, receipt: oracle::EditReceipt,
        original: (&BTreeMap<u32, u32>, &BTreeSet<u32>),
        live: (&SharedMap<u32, u32>, &imbl::OrdSet<u32>),
    ) {
        let prior = oracle::slot_value(rows, key);
        for current in [None, Some(0), Some(1), Some(u32::MAX)] {
            let (mut map, mut shared) = (live.0.clone(), live.1.clone());
            let (mut tree, mut standard) = (original.0.clone(), original.1.clone());
            oracle::indexed_edit(&mut map, &mut shared, key, current);
            oracle::sync_index(&mut standard, key, current);
            match current {
                Some(v) => tree.insert(key, v),
                None => tree.remove(&key),
            };
            let before = (map.clone(), shared.clone());
            let plan = oracle::ordered_undo(oracle::read_value(&tree, key), installed, receipt);
            let displaced = plan.map(|value| match value {
                Some(v) => tree.insert(key, v),
                None => tree.remove(&key),
            });
            let changed = oracle::guarded_sync(&mut standard, key, prior, plan.is_some());
            let first = oracle::undo_guarded_edit(&mut map, &mut shared, key, installed, receipt);
            assert!(oracle::undo_displacement(first, displaced, changed));
            let expected = oracle::undo_slots(rows, key, accepted, installed, current);
            check_undo_probes(expected, key, prior, original, (&tree, &standard), (&map, &shared));
            assert!(oracle::undo_effect(
                prior, installed, current, accepted, Tables::get(&map, &&key).copied(), (map == before.0, shared == before.1),
            ));
            let undone = (map.clone(), shared.clone());
            let again = oracle::undo_guarded_edit(&mut map, &mut shared, key, installed, receipt);
            assert!(oracle::undo_replay_effect(
                prior, installed, current, accepted, (first, again), (map == undone.0, shared == undone.1),
            ));
            assert!(oracle::undo_map_extent(expected, &tree, &map, (tree.len(), map.len())));
            check_sparse_members(oracle::odd_slots(expected), &standard, &shared);
        }
    }

    fn check_guarded_case(
        rows: oracle::Slots, (guard, expected): (u32, Option<u32>), (key, value): (u32, Option<u32>),
        (tree, local): (&BTreeMap<u32, u32>, &BTreeSet<u32>),
        (original, saved): (&SharedMap<u32, u32>, &imbl::OrdSet<u32>),
    ) {
        let allow = oracle::guard_matches(rows, guard, expected);
        let prior = oracle::slot_value(rows, key);
        let (mut map, mut shared) = (original.clone(), saved.clone());
        let (mut standard, mut ordered) = (local.clone(), tree.clone());
        let next = oracle::guarded_slots(rows, allow, key, value);
        let reply = oracle::guarded_edit(&mut map, &mut shared, guard, expected, key, value);
        let changed = oracle::guarded_sync(&mut standard, key, value, allow);
        let displaced = oracle::ordered_guard(rows, guard, expected, key, value)
            .map(|(target, made)| match made {
                Some(v) => ordered.insert(target, v),
                None => ordered.remove(&target),
            });
        assert!(oracle::ordered_guard_reply(prior, value, allow, reply, displaced, changed));
        assert!(oracle::guarded_extents(
            (original.len(), saved.len()), (map.len(), shared.len()), prior, value, allow,
        ));
        assert_eq!(oracle::read_slots(&map), next);
        assert!(oracle::guarded_indexes(next, &standard, (
            shared.contains(&0), shared.contains(&1), shared.contains(&u32::MAX),
        )));
        let edited = (map.clone(), shared.clone());
        let repeated = oracle::guarded_edit(&mut map, &mut shared, guard, expected, key, value);
        assert!(oracle::guarded_replay_effect(
            (guard, expected), (key, value), allow, repeated, (map == edited.0, shared == edited.1),
        ));
        check_guarded_undo(rows, key, value, allow, reply, (tree, local), (&map, &shared));
        assert!(oracle::slot_map_state(&map, next, map.len()));
        assert!(oracle::guarded_empty(
            oracle::slot_count(oracle::odd_slots(rows)), oracle::slot_count(oracle::odd_slots(next)),
            EmptyGroup::<u32>::is_none(saved), EmptyGroup::<u32>::is_none(&standard),
            EmptyGroup::<u32>::is_none(&shared),
        ));
        for probe in oracle::slot_keys() {
            let before = oracle::slot_value(rows, probe);
            let after = oracle::slot_value(next, probe);
            assert!(oracle::guarded_read(original, &map, probe, before, allow, key, value));
            assert!(oracle::guarded_read(tree, &ordered, probe, before, allow, key, value));
            assert!(oracle::guarded_members(
                &standard, probe, before, after, saved.contains(&probe), shared.contains(&probe),
            ));
            let found = ordered.first_where(None, Some(&probe), |_, v| oracle::index_member(*v));
            assert!(oracle::guarded_scan(
                oracle::indexed_first(next, None, Some(probe)), oracle::copy_hit(found),
                standard.range(..=probe).next().copied(),
            ));
        }
    }

    #[test]
    fn guarded_undo_rejects_stale_values_and_inconsistent_observations() {
        let inserted = Some((None, true));
        assert_eq!(oracle::ordered_undo(Some(1), Some(3), inserted), None);
        assert_eq!(oracle::ordered_undo(Some(3), Some(3), inserted), Some(None));
        assert!(!oracle::undo_displacement(Some((None, false)), None, false));
        assert!(!oracle::undo_replies(None, Some(3), Some(3), true, Some((Some(3), true)), inserted));
        assert!(!oracle::undo_snapshot(Some(1), Some(3), false, false));
        assert!(!oracle::undo_prefixes(1, 1, Some(1), Some(2), (1, 1), (1, 1)));
        assert!(!oracle::undo_scan((Some(3), None, None), None, None, Some((0, 3)), Some(0), None));
        assert!(!oracle::ordered_guard_reply(None, None, false, None, Some(None), false));
        assert!(!oracle::ordered_guard_reply(None, None, true, Some((None, false)), None, false));
        assert!(!oracle::restored_prefixes((Some(8), None, None), 0, 0, Some(8), (1, 1), (1, 1)));
        assert!(!oracle::undo_effect(None, Some(3), Some(1), true, None, (false, false)));
        assert!(!oracle::undo_replay_effect(None, Some(3), Some(1), true, (None, None), (true, false)));
        assert!(!oracle::guarded_replay_effect((0, None), (0, Some(1)), true, None, (false, true)));
        assert!(!oracle::guarded_extents((1, 1), (1, 1), Some(1), Some(2), true));
    }

    #[test]
    fn guarded_edits_recheck_the_live_key_and_preserve_the_snapshot() {
        for rows in oracle::slot_cases() {
            let mut original = imbl::OrdMap::<u32, u32>::new();
            let (mut saved, empty) = oracle::new_group::<u32, imbl::OrdSet<u32>>();
            let mut local = BTreeSet::new();
            let mut tree = BTreeMap::new();
            assert!(empty);
            for key in oracle::slot_keys() {
                let prior = oracle::slot_value(rows, key);
                oracle::seed_odd_index(&mut original, &mut local, &mut saved, key, prior);
                tree.extend(oracle::ordered_seed(rows, key));
            }
            for guard in oracle::slot_keys() {
                for expected in oracle::guard_cases(oracle::slot_value(rows, guard)) {
                    for key in oracle::slot_keys() {
                        for value in oracle::index_replacements() {
                            check_guarded_case(rows, (guard, expected), (key, value), (&tree, &local), (&original, &saved));
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn odd_payload_index_tracks_replacements_removals_and_replays() {
        assert!(!oracle::index_prefix(1, 1, Some(3), Some(2), (1, 1)));
        assert!(!oracle::index_ceiling(1, Some((1, 2)), Some(1)));
        assert!(!oracle::index_round_trip(None, Some(7), (Some(7), true), (true, false)));
        assert!(!oracle::index_last((Some(7), None, Some(9)), Some(0), Some(0)));
        assert!(!oracle::index_key_state(Some(7), true, true, Some(9), Some(9)));
        assert!(!oracle::index_replay(Some(7), Some(7), true, (1, 1)));
        assert!(!oracle::index_transition(Some(8), Some(7), (Some(8), true), (Some(8), true), (0, 0)));
        for rows in oracle::slot_cases() {
            let mut saved = imbl::OrdMap::<u32, u32>::new();
            let (mut index, empty) = oracle::new_group::<u32, imbl::OrdSet<u32>>();
            assert!(empty);
            let mut original = BTreeMap::new();
            let mut members = BTreeSet::new();
            for key in oracle::slot_keys() {
                let value = oracle::slot_value(rows, key);
                original.extend(oracle::ordered_seed(rows, key));
                oracle::seed_odd_index(&mut saved, &mut members, &mut index, key, value);
            }
            for key in oracle::slot_keys() {
                for value in oracle::index_replacements() {
                    let (mut map, mut shared) = (saved.clone(), index.clone());
                    let (mut tree, mut standard) = (original.clone(), members.clone());
                    let next = oracle::slot_edit(rows, key, value);
                    let projected = oracle::odd_slots(next);
                    for prior in oracle::index_priors(oracle::slot_value(rows, key), value) {
                        let before = shared.len();
                        let observed = oracle::indexed_edit(&mut map, &mut shared, key, value);
                        let changed = oracle::sync_index(&mut standard, key, value);
                        assert!(oracle::index_replay(prior, value, changed, (before, shared.len())));
                        assert!(oracle::index_last(projected, standard.last().copied(), shared.iter().next_back().copied()));
                        let displaced = match value {
                            Some(v) => tree.insert(key, v),
                            None => tree.remove(&key),
                        };
                        assert!(oracle::index_transition(
                            prior, value, observed, (displaced, changed), (before, shared.len()),
                        ));
                        assert!(oracle::slot_map_state(&map, next, map.len()));
                        check_sparse_rows(next, || map.iter().map(oracle::copy_row));
                        check_sparse_members(projected, &standard, &shared);
                        let initial = oracle::slot_value(rows, key);
                        let (mut undo_map, mut undo_index) = (map.clone(), shared.clone());
                        let undo = oracle::indexed_edit(&mut undo_map, &mut undo_index, key, initial);
                        assert!(oracle::index_round_trip(
                            initial, value, undo, (undo_map == saved, undo_index == index),
                        ));
                        assert!(oracle::index_extent(
                            &standard, &shared, (standard.len(), shared.len()), oracle::slot_count(projected),
                        ));
                        for probe in oracle::slot_keys() {
                            let rank = standard.range(..probe).count();
                            let mut reverse = shared.iter();
                            let row = tree.iter().filter(|(_, v)| oracle::index_member(**v)).nth_back(rank);
                            let observed = reverse.nth_back(rank).copied();
                            let mut reverse = reverse.rev().peekable();
                            assert!(oracle::odd_neighbors(
                                standard.len(), rank, oracle::copy_hit(row), reverse.peek().copied().copied(),
                                standard.iter().rev().skip(rank).nth(1).copied(),
                            ));
                            let mut minimum = None;
                            let rest = reverse.enumerate().inspect(|(offset, entry)| {
                                let current = **entry;
                                let forward = standard.range(..current).count();
                                let pair = forward_pair(
                                    tree.iter().filter(|(_, v)| oracle::index_member(**v)), standard.len(), forward, oracle::copy_hit,
                                );
                                let backward = reverse_pair(tree.iter().filter(|(_, v)| oracle::index_member(**v)).map(oracle::copy_row), standard.len(), forward);
                                assert!(oracle::odd_scan_step(
                                    &mut minimum, observed, current, tree.get(&current).copied(),
                                    (oracle::suffix_length(oracle::suffix_length(standard.len(), rank), 1), *offset, forward),
                                    pair, backward,
                                ));
                            }).count();
                            assert!(oracle::odd_minimum(
                                standard.len(), rank, minimum,
                                oracle::copy_hit(tree.iter().find(|(_, v)| oracle::index_member(**v))),
                            ));
                            assert!(oracle::odd_cursor(
                                standard.len(), rank, oracle::copy_hit(row), observed, rest,
                            ));
                            assert!(oracle::index_prefix(
                                key, probe, initial, value, (members.range(..=probe).count(), standard.range(..=probe).count()),
                            ));
                            let start = oracle::singleton_start(probe);
                            let odd = tree.first_where(start.as_ref(), Some(&probe), |_, v| oracle::index_member(*v));
                            assert!(oracle::index_ceiling(
                                probe, oracle::copy_hit(odd), shared.iter().nth(standard.range(..probe).count()).copied(),
                            ));
                            assert!(oracle::indexed_probe(
                                &tree, &standard, probe, oracle::slot_value(next, probe), shared.contains(&probe),
                            ));
                            assert!(oracle::index_key_state(
                                oracle::slot_value(next, probe), standard.contains(&probe), shared.contains(&probe),
                                oracle::indexed_lookup(&map, &standard, probe), oracle::slot_value(projected, probe),
                            ));
                            assert!(oracle::indexed_probe(
                                &saved, &members, probe, oracle::slot_value(rows, probe), index.contains(&probe),
                            ));
                        }
                        for after in oracle::slot_cuts() {
                            for through in oracle::slot_cuts() {
                                let left = tree.first_where(after.as_ref(), through.as_ref(), |k, _| standard.holds(k));
                                let right = tree.first_where(after.as_ref(), through.as_ref(), |k, _| shared.contains(k));
                                assert!(oracle::indexed_search(
                                    oracle::indexed_first(next, after, through), oracle::copy_hit(left), oracle::copy_hit(right),
                                ));
                            }
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn borrowed_writes_and_owned_takes_preserve_the_entire_saved_map() {
        let walk = |map: &SharedMap<u32, u32>| map.iter().map(oracle::copy_row).collect::<Vec<_>>();
        for rows in oracle::slot_cases() {
            let model: Vec<_> = oracle::slot_keys().into_iter()
                .filter_map(|key| oracle::ordered_seed(rows, key)).collect();
            let tree: BTreeMap<_, _> = model.iter().copied().collect();
            let saved: SharedMap<u32, u32> = model.iter().copied().collect();
            for key in [0, 1, 2, u32::MAX] {
                assert!(oracle::snapshot_reads(
                    &model, key, Tables::get(&tree, &key).copied(),
                    Tables::get(&saved, &key).copied(), Tables::get(&saved, &&key).copied(),
                ).0);
                let mut live = saved.clone();
                let taken = Rows::take(&mut live, &key);
                assert!(oracle::snapshot_take_rows(&model, key, taken, &walk(&live), &walk(&saved)).0);
                for value in [0, 7, u32::MAX] {
                    let mut live = saved.clone();
                    Edited::set(&mut live, &key, value);
                    let written = walk(&live);
                    assert!(oracle::snapshot_write(&model, key, value, &written, &walk(&saved)));
                    let fork = live.clone();
                    let taken = Rows::take(&mut live, &key);
                    assert!(oracle::snapshot_take_rows(&written, key, taken, &walk(&live), &walk(&fork)).0);
                }
            }
        }
    }

    #[test]
    fn borrowed_set_edits_preserve_siblings_and_the_saved_group() {
        let walk = |set: &imbl::OrdSet<u32>| set.iter().copied().collect::<Vec<_>>();
        let ordered = |set: &BTreeSet<u32>| set.iter().copied().collect::<Vec<_>>();
        let check_empty = |set: &imbl::OrdSet<u32>| {
            assert!(oracle::snapshot_empty(
                &walk(set), set.len(), EmptyGroup::<u32>::is_none(set), EmptyGroup::<&u32>::is_none(set),
            ));
        };
        for rows in oracle::slot_cases() {
            let model: Vec<_> = oracle::slot_keys().into_iter().filter(|&k| oracle::slot_present(rows, k)).collect();
            let tree: BTreeSet<_> = model.iter().copied().collect();
            let mut saved = <imbl::OrdSet<u32> as EmptyGroup<&u32>>::none();
            check_empty(&saved);
            assert!(oracle::vacant_group(
                EmptyGroup::<&u32>::is_none(&saved), saved.len(),
                saved.iter().next().copied(), saved.iter().next_back().copied(),
            ));
            for &item in &model { saved.enter(&item); }
            for item in [0, 1, 2, u32::MAX] {
                assert!(oracle::snapshot_holds(&model, item, tree.holds(&item), tree.holds(&&item), saved.contains(&item)));
                let (mut local, mut shared) = (tree.clone(), saved.clone());
                let added = local.enter(&item);
                let inserted = shared.enter(&item);
                assert!(oracle::snapshot_enter(&model, item, added, &ordered(&local), &ordered(&tree)));
                assert!(oracle::snapshot_enter(&model, item, inserted, &walk(&shared), &walk(&saved)));
                check_empty(&shared);
                let (mut local, mut shared) = (tree.clone(), saved.clone());
                let removed = local.leave(&&item);
                let taken = shared.leave(&&item);
                assert!(oracle::snapshot_leave(&model, item, removed, &ordered(&local), &ordered(&tree)));
                assert!(oracle::snapshot_leave(&model, item, taken, &walk(&shared), &walk(&saved)));
                check_empty(&shared);
            }
        }
    }

    #[test]
    fn adapter_calls_follow_the_live_map_across_take_write_and_replay() {
        let sample = |map: &SharedMap<u32, u32>| (
            (map.get(&0).copied(), map.get(&1).copied(), map.get(&u32::MAX).copied()), map.len(),
        );
        for original in oracle::slot_cases() {
            let entries = oracle::slot_keys().into_iter().filter_map(|k| oracle::ordered_seed(original, k));
            let saved: SharedMap<_, _> = entries.clone().collect();
            let mut tree: BTreeMap<_, _> = entries.collect();
            let mut live = saved.clone();
            let mut rows = original;
            for key in oracle::slot_keys() {
                for value in [None, Some(0), Some(u32::MAX), None, None] {
                    if let Some(v) = value {
                        assert!(oracle::shared_set_call(rows, original, key, v, |k, made| {
                            Edited::set(&mut live, &k, made);
                            let first = sample(&live);
                            let checkpoint = sample(&saved);
                            Edited::set(&mut live, k, made);
                            (first, (checkpoint, sample(&saved)), sample(&live))
                        }).0);
                        tree.insert(key, v);
                    } else {
                        assert!(oracle::shared_take_call(rows, original, key, |k| {
                            let taken = Rows::take(&mut live, &k);
                            let first = sample(&live);
                            let checkpoint = sample(&saved);
                            let replay = Rows::take(&mut live, &k);
                            (taken, first, (checkpoint, sample(&saved)), replay, sample(&live))
                        }).0);
                        tree.remove(&key);
                    }
                    rows = oracle::slot_edit(rows, key, value);
                    for probe in [0, 1, 2, u32::MAX] {
                        assert!(oracle::tree_get_call(rows, probe, |k| (Tables::get(&tree, &k).copied(), tree.len())).0);
                        assert!(oracle::shared_get_call(rows, original, probe, |k| (
                            Tables::get(&live, &k).copied(), Tables::get(&live, &&k).copied(),
                            Tables::get(&saved, &&k).copied(), Tables::get(&saved, &k).copied(),
                        )).0);
                    }
                    for after in oracle::slot_cuts() {
                        for through in oracle::slot_cuts() {
                            for odd in [false, true] {
                                assert!(oracle::first_where_call(rows, after, through, odd, |lo, hi, filter| {
                                    let visits = std::cell::Cell::new(0usize);
                                    let hit = tree.first_where(lo.as_ref(), hi.as_ref(), |_, v| {
                                        visits.set(visits.get() + 1);
                                        oracle::passes_filter(*v, filter)
                                    });
                                    (oracle::copy_hit(hit), visits.get())
                                }).0);
                            }
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn borrowed_member_calls_replay_under_owned_names_and_leave_the_snapshot_alone() {
        let tree_sample = |set: &BTreeSet<u32>| (
            (set.contains(&0), set.contains(&1), set.contains(&u32::MAX)), set.len(),
        );
        let sample = |set: &imbl::OrdSet<u32>| (
            (set.contains(&0), set.contains(&1), set.contains(&u32::MAX)), set.len(),
        );
        for original in oracle::slot_cases() {
            let mut saved = <imbl::OrdSet<u32> as EmptyGroup<&u32>>::none();
            assert!(oracle::none_call(|| (sample(&<imbl::OrdSet<u32> as EmptyGroup<u32>>::none()), sample(&saved))).0);
            let mut local = BTreeSet::new();
            for item in oracle::slot_keys() {
                if oracle::slot_present(original, item) {
                    saved.insert(item);
                    local.insert(item);
                }
            }
            let mut live = saved.clone();
            let mut rows = original;
            for item in oracle::slot_keys() {
                for removing in [true, false, true] {
                    if removing {
                        assert!(oracle::leave_call(rows, original, item, |k| {
                            let first = (live.leave(&&k), sample(&live));
                            let checkpoint = sample(&saved);
                            (
                                (local.leave(&&k), tree_sample(&local), local.leave(&k), tree_sample(&local)),
                                (first.0, first.1, live.leave(&k), sample(&live)),
                                (checkpoint, sample(&saved)), (local.holds(&k), live.contains(&k)),
                            )
                        }).0);
                    } else {
                        assert!(oracle::enter_call(rows, original, item, |k| {
                            let first = (live.enter(&k), sample(&live));
                            let checkpoint = sample(&saved);
                            (
                                (local.enter(&k), tree_sample(&local), local.enter(k), tree_sample(&local)),
                                (first.0, first.1, live.enter(k), sample(&live)),
                                (checkpoint, sample(&saved)), (local.holds(&k), live.contains(&k)),
                            )
                        }).0);
                    }
                    rows = oracle::slot_member_plan(rows, item, removing).0;
                    for probe in [0, 1, 2, u32::MAX] {
                        assert!(oracle::holds_call(rows, probe, |k| (local.holds(&k), local.holds(&&k), local.len())).0);
                    }
                    assert!(oracle::is_none_call(rows, original, || (
                        EmptyGroup::<u32>::is_none(&live), EmptyGroup::<&u32>::is_none(&live),
                        EmptyGroup::<&u32>::is_none(&saved), EmptyGroup::<u32>::is_none(&saved),
                    )).0);
                }
            }
        }
    }

    #[test]
    fn adapter_calls_forward_the_request_even_when_answers_coincide() {
        let empty = (None, None, None);
        let one = (None, Some(7), None);
        let absent = ((false, false, false), 0);
        let present = ((false, true, false), 1);
        assert!(oracle::tree_get_call(empty, 1, |key| {
            assert_eq!(key, 1);
            (None, 0)
        }).0);
        assert!(oracle::shared_get_call(empty, empty, 1, |key| {
            assert_eq!(key, 1);
            (None, None, None, None)
        }).0);
        assert!(oracle::first_where_call(empty, Some(0), Some(1), true, |lo, hi, odd| {
            assert_eq!((lo, hi, odd), (Some(0), Some(1), true));
            (None, 0)
        }).0);
        assert!(oracle::shared_set_call(one, empty, 1, 7, |key, value| {
            assert_eq!((key, value), (1, 7));
            ((one, 1), ((empty, 0), (empty, 0)), (one, 1))
        }).0);
        assert!(oracle::shared_take_call(empty, empty, 1, |key| {
            assert_eq!(key, 1);
            (None, (empty, 0), ((empty, 0), (empty, 0)), None, (empty, 0))
        }).0);
        assert!(oracle::holds_call(empty, 0, |item| {
            assert_eq!(item, 0);
            (false, false, 0)
        }).0);
        assert!(oracle::enter_call(one, empty, 1, |item| {
            assert_eq!(item, 1);
            let unchanged = (false, present, false, present);
            (unchanged, unchanged, (absent, absent), (true, true))
        }).0);
        assert!(oracle::leave_call(empty, empty, 1, |item| {
            assert_eq!(item, 1);
            let unchanged = (false, absent, false, absent);
            (unchanged, unchanged, (absent, absent), (false, false))
        }).0);
        assert_eq!(oracle::none_call(|| (absent, present)), (false, (absent, present)));
        let readings = (true, true, false, false);
        assert_eq!(oracle::is_none_call(empty, one, || readings), (true, readings));
    }

    #[test]
    fn adapter_call_checks_reject_wrong_answers_replays_and_snapshot_leaks() {
        let empty = (None, None, None);
        let one = (Some(7), None, None);
        let absent = ((false, false, false), 0);
        let present = ((true, false, false), 1);
        assert!(!oracle::tree_get_call(one, 0, |_| (Some(8), 1)).0);
        assert!(!oracle::shared_get_call(empty, one, 0, |_| (None, None, None, None)).0);
        assert!(!oracle::first_where_call(one, Some(0), None, false, |_, _, _| (Some((0, 7)), 1)).0);
        assert!(!oracle::shared_set_call(empty, empty, 0, 7, |_, _| ((one, 1), ((one, 1), (one, 1)), (one, 1))).0);
        assert!(!oracle::shared_take_call(one, one, 0, |_| (Some(7), (empty, 1), ((one, 1), (one, 1)), None, (empty, 1))).0);
        assert!(!oracle::holds_call(one, 0, |_| (true, false, 1)).0);
        let added = (true, present, false, present);
        let removed = (true, absent, false, absent);
        for snapshots in [((one, 1), (empty, 0)), ((empty, 0), (one, 1))] {
            assert!(!oracle::shared_set_call(empty, empty, 0, 7, |_, _| ((one, 1), snapshots, (one, 1))).0);
            assert!(!oracle::shared_take_call(one, one, 0, |_| (Some(7), (empty, 0), snapshots, None, (empty, 0))).0);
        }
        for snapshots in [(absent, present), (present, absent)] {
            assert!(!oracle::enter_call(empty, empty, 0, |_| (added, added, snapshots, (true, true))).0);
            assert!(!oracle::leave_call(one, one, 0, |_| (removed, removed, snapshots, (false, false))).0);
        }
        assert!(!oracle::enter_call(empty, empty, 0, |_| ((true, absent, false, present), added, (absent, absent), (true, true))).0);
        assert!(!oracle::leave_call(one, one, 0, |_| (removed, removed, (absent, absent), (false, false))).0);
        assert!(!oracle::leave_call(one, one, 0, |_| (removed, (true, absent, false, present), (present, present), (false, false))).0);
        assert!(!oracle::none_call(|| (((false, false, false), 1), ((false, false, false), 1))).0);
        assert!(!oracle::is_none_call(empty, one, || (true, true, true, true)).0);
        let lookup = (Some(7), 2);
        assert_eq!(oracle::tree_get_call(one, 0, |_| lookup), (false, lookup));
        let reads = (None, None, Some(7), None);
        assert_eq!(oracle::shared_get_call(empty, one, 0, |_| reads), (false, reads));
        let scan = (Some((0, 7)), 2);
        assert_eq!(oracle::first_where_call(one, None, None, false, |_, _, _| scan), (false, scan));
        let write = ((one, 1), ((empty, 0), (empty, 0)), (empty, 0));
        assert_eq!(oracle::shared_set_call(empty, empty, 0, 7, |_, _| write), (false, write));
        let take = (Some(7), (empty, 0), ((one, 1), (one, 1)), Some(7), (empty, 0));
        assert_eq!(oracle::shared_take_call(one, one, 0, |_| take), (false, take));
        assert!(!oracle::shared_take_call(one, one, 0, |_| (Some(7), (empty, 0), ((one, 1), (one, 1)), None, (one, 1))).0);
        let probe = (true, true, 2);
        assert_eq!(oracle::holds_call(one, 0, |_| probe), (false, probe));
        let twice_added = (true, present, true, present);
        let twice_removed = (true, absent, true, absent);
        for (local, shared) in [(twice_added, added), (added, twice_added)] {
            let insert = (local, shared, (absent, absent), (true, true));
            assert_eq!(oracle::enter_call(empty, empty, 0, |_| insert), (false, insert));
        }
        for (local, shared) in [(twice_removed, removed), (removed, twice_removed)] {
            let remove = (local, shared, (present, present), (false, false));
            assert_eq!(oracle::leave_call(one, one, 0, |_| remove), (false, remove));
        }
        for disagreement in [(false, true), (true, false)] {
            assert!(!oracle::enter_call(empty, empty, 0, |_| (added, added, (absent, absent), disagreement)).0);
            assert!(!oracle::leave_call(one, one, 0, |_| (removed, removed, (present, present), disagreement)).0);
        }
        assert_eq!(oracle::none_call(|| (absent, present)), (false, (absent, present)));
        let readings = (true, true, false, true);
        assert_eq!(oracle::is_none_call(empty, one, || readings), (false, readings));
    }

    #[test]
    fn snapshot_checks_reject_stale_loans_damaged_siblings_and_excess_visits() {
        let rows = [(0, 8), (1, 7), (2, 9)];
        assert!(!oracle::snapshot_reads(&rows, 1, Some(7), Some(7), None).0);
        assert!(!oracle::snapshot_write(&rows, 1, 0, &[(0, 8), (1, 0), (2, 8)], &rows));
        assert!(!oracle::snapshot_write(&rows, 1, 7, &rows, &[(0, 8), (1, 7), (2, 0)]));
        assert!(!oracle::snapshot_take_rows(&rows, 1, Some(8), &[(0, 8), (2, 9)], &rows).0);
        assert!(!oracle::snapshot_holds(&[1], 1, true, false, true));
        assert!(!oracle::snapshot_enter(&[0, 2], 1, true, &[0, 1], &[0, 2]));
        assert!(!oracle::snapshot_leave(&[0, 2], 2, true, &[0], &[0]));
        assert!(!oracle::snapshot_empty(&[], 0, true, false));
        assert!(!oracle::snapshot_scan(&rows, None, None, true, Some((1, 7)), &rows).0);
        assert!(!oracle::snapshot_scan(&rows, None, None, true, Some((1, 7)), &[(1, 7)]).0);
        assert!(!oracle::snapshot_scan(&rows, None, None, true, Some((1, 7)), &[(0, 9), (1, 7)]).0);
    }

    #[test]
    fn map_adapters_agree_at_unsigned_endpoints() {
        assert!(!oracle::ranked_interval(0, 1, Some((1, 7)), Some((1, 7)), 1, 1));
        assert!(!oracle::write_descent(Some((2, 7)), (1, 8), 2, Some(7)));
        assert!(!oracle::write_minimum(2, 2, Some((0, 7)), Some((0, 7)), Some((0, 7))));
        assert!(!oracle::write_reverse_neighbors(2, 7, Some((2, 7)), Some((3, 8)), Some((3, 8))));
        assert!(!oracle::write_cursor(1, 7, 2, 0, 0, Some((1, 7)), 1));
        assert!(!oracle::written_residue(1, 7, 1, 0, Some((1, 7)), Some((1, 8)), 0));
        assert!(!oracle::adapter_ranks((0, 0), (1, 0), true));
        assert!(!oracle::write_predecessor(1, None, None, Some((0, 7))));
        assert!(!oracle::write_suffix(1, Some((1, 7)), Some((1, 7))));
        assert!(!oracle::interval_after_back(2, Some((1, 7)), Some((1, 7)), 0));
        use std::ops::Bound::{Excluded, Included, Unbounded};

        let mut tree = BTreeMap::<u32, u32>::new();
        let mut shared = imbl::OrdMap::<u32, u32>::new();
        assert!(!oracle::write_partition((1, 2), (0, 0), (1, 1), None));
        assert!(!oracle::interval_filter_rank(1, 1, true));
        assert!(!oracle::endpoint_write_result(3, Some(10), 3));
        assert!(!oracle::endpoint_take_result(2, Some(7), 1));
        assert!(!oracle::endpoint_values(2, Some(10), Some(8), Some(9)));
        assert!(!oracle::remaining_values(1, None, Some(8), None));
        assert!(!oracle::endpoint_snapshot(Some(7), Some(8), Some(9), 3));
        assert!(!oracle::endpoint_interval_count(2, 0, u32::MAX, 1));
        for (step, (key, value, probe)) in oracle::endpoint_writes().into_iter().enumerate() {
            let prior_size = tree.len();
            let below = tree.range(..key).count();
            let through = tree.range(..=key).count();
            let suffix = (Excluded(key), Unbounded);
            let predecessor = oracle::copy_hit(tree.range(..key).next_back());
            let successor = oracle::copy_hit(tree.range(suffix).next());
            let displaced = tree.insert(key, value);
            assert!(oracle::write_suffix(key, successor, oracle::copy_hit(tree.range(suffix).next())));
            assert!(oracle::write_partition(
                (prior_size, tree.len()), (below, tree.range(..key).count()),
                (through, tree.range(..=key).count()), displaced,
            ));
            assert!(oracle::endpoint_write_result(step, displaced, tree.len()));
            assert!(oracle::compare_write(&mut shared, key, value, displaced, probe, tree.get(&probe).copied()));
            assert!(oracle::adapter_ranks(
                (tree.range(..probe).count(), shared.iter().take_while(|(k, _)| oracle::rank_prefix(**k, probe, false)).count()),
                (tree.range(..=probe).count(), shared.iter().take_while(|(k, _)| oracle::rank_prefix(**k, probe, true)).count()),
                tree.contains_key(&probe),
            ));
            assert!(oracle::write_predecessor(
                key, predecessor, oracle::copy_hit(tree.range(..key).next_back()),
                oracle::copy_hit(shared.iter().rev().find(|(k, _)| oracle::rank_prefix(**k, key, false))),
            ));
            let mut cursor = shared.iter();
            let above = tree.range(suffix).count();
            let mut reverse = shared.iter();
            let observed = oracle::copy_hit(reverse.nth_back(above));
            let mut reverse = reverse.rev().peekable();
            assert!(oracle::write_reverse_neighbors(
                key, value, observed, oracle::copy_hit(reverse.peek().copied()), predecessor,
            ));
            let mut minimum = None;
            let rest = reverse.enumerate().inspect(|(offset, entry)| {
                let current = oracle::copy_row(*entry);
                let forward = tree.range(..current.0).count();
                let pair = forward_pair(tree.iter(), tree.len(), forward, oracle::copy_hit);
                let backward = reverse_pair(tree.iter().map(oracle::copy_row), tree.len(), forward);
                assert!(oracle::write_scan_step(
                    &mut minimum, observed, current, key, tree.get(&current.0).copied(),
                    (below, *offset, forward),
                    pair, backward, value,
                ));
            }).count();
            assert!(oracle::write_minimum(
                key, below, minimum, oracle::copy_hit(tree.range(..key).next()), predecessor,
            ));
            assert!(oracle::write_cursor(
                key, value, tree.len(), above, below, observed, rest,
            ));
            assert!(oracle::written_residue(
                key, value, tree.len(), below, oracle::copy_hit(tree.iter().nth(below)),
                oracle::copy_hit(cursor.nth(below)), cursor.count(),
            ));
            assert!(oracle::endpoint_values(
                step, shared.get(&0).copied(), shared.get(&1).copied(), shared.get(&u32::MAX).copied(),
            ));
            assert!(oracle::same_lookup(&tree, &shared, key, tree.get(&key).copied()));
            for (low, high) in oracle::endpoint_intervals() {
                let count = tree.range((Excluded(low), Included(high))).count();
                assert!(oracle::interval_outside(
                    tree.len(), tree.range(..=low).count(), count, tree.range((Excluded(high), Unbounded)).count(),
                ));
                assert!(oracle::interval_ranks(tree.range(..=low).count(), tree.range(..=high).count(), count));
                assert!(oracle::endpoint_interval_count(step, low, high, count));
                let mut span = tree.range((Excluded(low), Included(high)));
                let mut backwards = span.clone();
                assert!(oracle::interval_after_back(
                    count, oracle::copy_hit(backwards.next_back()), oracle::copy_hit(backwards.next()), backwards.count(),
                ));
                assert!(oracle::interval_edges(
                    low, high, oracle::hit_key(span.clone().next()), oracle::hit_key(span.clone().next_back()),
                ));
                assert!(oracle::endpoint_span(count, oracle::hit_key(span.clone().next()), oracle::hit_key(span.next_back())));
                let native = tree.range((Excluded(low), Included(high))).find(|(k, _)| oracle::endpoint_candidate(**k));
                let found = tree.first_where(Some(&low), Some(&high), |_, v| oracle::endpoint_filter(*v));
                let rejected = tree.range((Excluded(low), Included(high)))
                    .take_while(|(k, _)| !oracle::endpoint_candidate(**k)).count();
                assert!(oracle::ranked_interval(
                    low, high, oracle::copy_hit(found), oracle::copy_hit(native), count, rejected,
                ));
                assert!(oracle::filtered_endpoint(
                    low, high, shared.get(&u32::MAX).copied(), oracle::copy_hit(found),
                ));
            }
        }
        let saved = shared.clone();
        let original = tree.clone();
        for (step, key) in oracle::endpoint_takes().into_iter().enumerate() {
            let removed = tree.remove(&key);
            assert!(oracle::take_boundary(
                key, oracle::hit_key(tree.range(..key).next_back()), oracle::hit_key(tree.range(key..).next()),
            ));
            assert!(oracle::endpoint_take_result(step, removed, tree.len()));
            assert!(oracle::snapshot_take(key, saved.get(&key).copied(), removed, tree.len()));
            assert!(oracle::compare_take(&mut shared, key, removed, 1, tree.get(&1).copied()));
            assert!(oracle::remaining_values(
                step, shared.get(&0).copied(), shared.get(&1).copied(), shared.get(&u32::MAX).copied(),
            ));
            assert!(oracle::endpoint_snapshot(
                saved.get(&0).copied(), saved.get(&1).copied(), saved.get(&u32::MAX).copied(), saved.len(),
            ));
            assert!(oracle::same_lookup(&tree, &shared, key, None));
            assert!(oracle::same_lookup(&original, &saved, key, original.get(&key).copied()));
        }
    }

    #[test]
    fn a_shared_map_is_a_map() {
        assert!(!oracle::detached_descent(Some((1, 7)), (2, 8), Some(8), Some(8)));
        assert!(!oracle::detached_descent(Some((2, 7)), (1, 8), Some(8), Some(7)));
        assert!(!oracle::detached_minimum(2, 2, Some((1, 7)), Some((1, 7)), Some((1, 7))));
        assert!(!oracle::detached_reverse_neighbors(1, Some((2, 7)), Some((1, 8)), Some((1, 8))));
        assert!(!oracle::detached_cursor(2, 1, 1, Some((1, 7)), Some((1, 8)), 0));
        assert!(!oracle::detached_residue(1, 2, 1, None, None, 0));
        assert!(!oracle::edit_prefix(1, 0, Some(7), None, (1, 0)));
        assert!(!oracle::detached_read(1, Some(7), Some(7), Some((1, 7)), Some(7)));
        assert!(!oracle::detached_payload(0, Some((1, 7)), Some((1, 8))));
        assert!(!oracle::detached_predecessor(1, Some((1, 7)), Some((1, 7)), 1));
        assert!(!oracle::restored_fork(Some(7), None, None, true));
        let (mut map, mut plain) = (imbl::OrdMap::<u32, u32>::default(), Vec::new());
        assert!(oracle::history_origin(oracle::shared_history_failure(&map, 1), true));
        assert!(!oracle::detached_gap(1, true, Some(1), Some(1), Some(1)));
        assert!(!oracle::shared_snapshot_key(&map, 1, 0));
        let mut before = Vec::new();
        agrees_table(&map, &plain);
        for step in oracle::shared_map_steps() {
            let (key, snapshot, held, edit) = oracle::plan_edit(&plain, step);
            assert!(oracle::shared_before_edit(&map, step, key, held), "{step} {key} {held:?}");
            let mut detached = map.clone();
            let removed = Rows::take(&mut detached, &key);
            let rank = map.iter().take_while(|(k, _)| oracle::rank_prefix(**k, key, false)).count();
            assert!(oracle::detached_predecessor(
                rank, oracle::copy_hit(map.iter().take(rank).last()), oracle::copy_hit(detached.iter().take(rank).last()), key,
            ));
            let successor = map.iter().find(|(k, _)| oracle::rank_prefix(key, **k, false));
            let mut cursor = detached.iter();
            let at_rank = cursor.nth(rank);
            let mut reverse = detached.iter();
            let prior = reverse.nth_back(oracle::suffix_length(detached.len(), rank));
            let mut reverse = reverse.rev().peekable();
            assert!(oracle::detached_reverse_neighbors(
                rank, oracle::copy_hit(prior), oracle::copy_hit(reverse.peek().copied()),
                oracle::copy_hit(map.iter().rev().filter(|(k, _)| oracle::rank_prefix(**k, key, false)).nth(1)),
            ));
            let mut minimum = None;
            let rest = reverse.enumerate().inspect(|(offset, entry)| {
                let current = oracle::copy_row(*entry);
                let forward = plain.iter().filter(|row| oracle::rank_prefix(row.0, current.0, false)).count();
                let pair = forward_pair(map.iter(), map.len(), forward, oracle::copy_hit);
                let backward = reverse_pair(map.iter().map(oracle::copy_row), map.len(), forward);
                assert!(oracle::detached_scan_step(
                    &mut minimum, oracle::copy_hit(prior), current, map.get(&current.0).copied(), oracle::get(&plain, current.0),
                    (oracle::suffix_length(rank, 1), *offset, forward),
                    pair, backward, key,
                ));
            }).count();
            assert!(oracle::detached_minimum(
                key, rank, minimum, oracle::copy_hit(map.iter().next()), oracle::copy_hit(prior),
            ));
            assert!(oracle::detached_cursor(
                key, detached.len(), rank, oracle::copy_hit(map.iter().take(rank).last()),
                oracle::copy_hit(prior), rest,
            ));
            assert!(oracle::detached_residue(
                key, rank, detached.len(), oracle::copy_hit(successor), oracle::copy_hit(at_rank), cursor.count(),
            ));
            assert!(oracle::detached_read(
                key, held, removed, map.iter().find_map(|row| oracle::detached_row(oracle::copy_row(row), key)),
                detached.get(&key).copied(),
            ));
            assert!(oracle::detached_gap(
                key, held.is_some(), oracle::hit_key(map.iter().nth(rank)), oracle::hit_key(at_rank),
                oracle::hit_key(successor),
            ));
            assert!(oracle::detached_neighbors(
                key, rank, detached.len(), oracle::hit_key(detached.iter().take(rank).last()),
                oracle::hit_key(detached.iter().nth(rank)),
            ));
            assert!(oracle::detached_suffix(
                held, map.iter().rev().take_while(|(k, _)| oracle::rank_prefix(key, **k, true)).count(),
                detached.iter().rev().take_while(|(k, _)| oracle::rank_prefix(key, **k, true)).count(),
                map.iter().rev().take_while(|(k, _)| oracle::rank_prefix(key, **k, false)).count(),
            ));
            assert!(oracle::detached_size(map.len(), detached.len(), held), "{step} {key}");
            assert!(oracle::edit_prefix(key, 12, held, None, (
                map.iter().take_while(|(k, _)| oracle::rank_prefix(**k, 12, true)).count(),
                detached.iter().take_while(|(k, _)| oracle::rank_prefix(**k, 12, true)).count(),
            )));
            assert!(oracle::detached_ranks(
                rank,
                map.iter().take_while(|(k, _)| oracle::rank_prefix(**k, key, true)).count(),
                detached.iter().take_while(|(k, _)| oracle::rank_prefix(**k, key, true)).count(), held,
            ), "{step} {key}");
            assert!(oracle::detached_entry(
                held, removed, detached.get(&key).copied(), map.get(&key).copied(),
            ), "{step} {key}");
            let displaced = removed.and_then(|value| detached.insert(key, value));
            assert!(oracle::restored_rank_row(
                oracle::copy_hit(map.iter().nth(rank)), oracle::copy_hit(detached.iter().nth(rank)), key, held,
            ));
            assert!(oracle::restored_fork(held, displaced, detached.get(&key).copied(), detached == map), "{step} {key}");
            assert!(oracle::fork_extents(
                map.len(), detached.len(), oracle::hit_key(detached.iter().next()),
                oracle::hit_key(detached.iter().next_back()),
            ), "{step} {key}");
            let saved = before.len();
            oracle::save_snapshot(&mut before, snapshot, || (map.clone(), plain.clone()));
            assert!(oracle::map_snapshot_check(
                step, snapshot, saved, before.len(), before.get(saved).is_some(),
            ), "{step}");
            if let Some((fork, _)) = before.get(saved) {
                assert!(oracle::captured_map(fork, &map, key, fork.len(), map.len()), "{step}");
            }
            let prior = plain.clone();
            match edit {
                oracle::Edit::Replace => {
                    let observed = oracle::replace_and_record(&mut map, &mut plain, key, step);
                    assert!(oracle::replacement_visible(step, observed, oracle::get(&plain, key)), "{step}");
                }
                oracle::Edit::Insert => {
                    let result = change_one(&mut map, key, |previous| oracle::try_insert(previous, step));
                    assert!(oracle::insert_and_record(&map, &mut plain, key, held, result, step), "{step}");
                }
                oracle::Edit::Increment => {
                    alter(&mut map, key, oracle::bump);
                    oracle::record_increment(&mut plain, key, held);
                }
                oracle::Edit::KeepEven => {
                    alter(&mut map, key, oracle::discard_odd);
                    oracle::record_even(&mut plain, key, held);
                }
                oracle::Edit::Remove => {
                    assert!(oracle::take_and_record(&mut map, &mut plain, key, held), "{step}");
                }
            }
            assert!(oracle::shared_edit(&map, step, key, held), "{step} {key} {held:?}");
            let expected = oracle::scheduled_value(step, held);
            let (matches, written) = oracle::check_written(&plain, key, prior.len(), map.len(), held, expected);
            assert!(oracle::rank_payload(key, written, oracle::copy_hit(map.iter().nth(rank))), "{step}");
            assert!(oracle::edit_extent(prior.len(), map.len(), held, written), "{step}");
            assert!(oracle::map_edit_rank(
                rank, map.iter().take_while(|(k, _)| oracle::rank_prefix(**k, key, false)).count(),
                map.iter().take_while(|(k, _)| oracle::rank_prefix(**k, key, true)).count(), written,
            ), "{step}");
            if let Some((fork, _)) = before.get(saved) {
                assert!(oracle::map_fork(fork, &map, key, held, written), "{step}");
                assert!(oracle::shared_fork_size(fork.len(), prior.len(), map.len(), held, written), "{step}");
                for probe in oracle::map_probes() {
                    assert!(oracle::shared_fork_probe(fork, &map, step, probe), "{step} {probe}");
                    assert!(oracle::map_frame(key, probe, oracle::read_value(fork, probe), oracle::read_value(&map, probe)));
                }
            }
            assert!(matches, "{step} written={written:?} expected={expected:?}");
            assert!(oracle::map_model(&plain, map.len()), "{step}");
            agrees_table(&map, &plain);
            let failure = oracle::transition_failure(&map, &prior, &plain, key, written);
            if let Some((probe, previous, model, actual)) = failure {
                assert!(oracle::replay_edit(&map, failure, key, written));
                panic!("{probe} previous={previous:?} model={model:?} actual={actual:?}");
            }
        }
        oracle::write_pair(&mut map, (3, 10), (8, 20));
        let mut both = map.clone();
        alter(&mut map, 3, |held| oracle::discard_value(held, 10));
        assert!(oracle::check_fork(&map, &both, 3, 8, (None, Some(20)), (Some(10), Some(20))));
        alter(&mut map, 3, |held| oracle::fill_missing(held, 11));
        assert!(oracle::check_pair(&map, 3, 8, (Some(11), Some(20))));
        alter(&mut map, 8, oracle::bump_present);
        alter(&mut map, 8, |held| oracle::discard_value(held, 21));
        assert!(oracle::check_fork(&map, &both, 3, 8, (Some(11), None), (Some(10), Some(20))));
        assert!(oracle::check_overwrite(&mut map, 3, 12, 13, 8));
        assert!(oracle::overwrite_fork(oracle::read_pair(&map, 3, 8), oracle::read_pair(&both, 3, 8)));
        let taken = Rows::take(&mut map, &3);
        let repeated = Rows::take(&mut map, &3);
        assert!(oracle::overwrite_removed(
            taken, repeated, oracle::read_value(&map, 3), oracle::read_value(&both, 3),
        ));
        let taken = Rows::take(&mut both, &8);
        assert!(oracle::fork_take(
            taken, oracle::read_value(&both, 8), oracle::read_value(&map, 8), oracle::read_value(&both, 3),
        ));
        assert!(oracle::complete_map_history(oracle::shared_map_steps().end, before.len()));
        let removed = Rows::take(&mut both, &3);
        let repeated = Rows::take(&mut both, &3);
        assert!(oracle::fork_sibling_removed(
            removed, repeated, oracle::read_value(&map, 3), oracle::read_value(&both, 3),
        ));
        Edited::set(&mut map, 3, 14);
        Edited::set(&mut both, 8, 22);
        assert!(oracle::fork_refilled(oracle::read_pair(&map, 3, 8), oracle::read_pair(&both, 3, 8)));
        let live_old = Rows::take(&mut map, &3);
        let saved_old = Rows::take(&mut both, &8);
        alter(&mut map, 3, |_| saved_old);
        alter(&mut both, 8, |_| live_old);
        assert!(oracle::fork_exchange(
            live_old, saved_old, oracle::read_value(&map, 3), oracle::read_value(&both, 8),
        ));
        for (index, (map, plain)) in before.iter().enumerate() {
            let end = oracle::map_snapshot_end(index);
            assert!(oracle::history_origin(oracle::shared_history_failure(map, index), false), "{end}");
            assert!(oracle::map_model(plain, map.len()));
            agrees_table(map, plain);
        }
    }

    #[test]
    fn a_timestamp_search_excludes_the_previous_cut_and_includes_the_last_instant() {
        assert!(!oracle::ranked_instant(0, 2, 1, Some(1), Some(2)));
        assert!(oracle::instant_descent(Some(2), 1, None, 2));
        assert!(!oracle::instant_descent(Some(2), 2, None, 2));
        assert!(!oracle::instant_minimum(None, 1, 2, Some(1), Some(1)));
        assert!(!oracle::instant_neighbors(2, Some(0), Some(0), Some(0)));
        assert!(!oracle::instant_cursor(Some(1), 2, 1, Some(1), Some(1), 0));
        assert!(!oracle::instant_residue(2, Some(0), Some(0), 1));
        assert!(!oracle::second_instant_rank(usize::MAX, 0, Some(1), Some(1)));
        assert!(!oracle::time_partition_sizes(1, 1, 1, (Some(0), Some(1))));
        assert!(!oracle::time_resume_count(1, Some(i64::MAX), 1));
        assert!(!oracle::time_after_back(2, Some(0), Some(1), Some(1), (Some(1), Some(0), Some(1))));
        assert!(!oracle::instant_middle(2, Some(0), Some(0)));
        assert!(!oracle::instant_window(0, 1, 0, Some(0), None));
        assert!(!oracle::time_clipped_rank(0, 2, 2, true));
        let times = BTreeMap::from(oracle::instant_rows());
        assert!(!oracle::time_reverse_pair(2, Some(0), Some(1), Some(1), Some(1)));
        let first = |after: Option<i64>, through: i64| {
            let hit = times.first_where(after.as_ref(), Some(&through), |_, _| true);
            let (matches, time) = oracle::check_instant(hit, after, through);
            assert!(matches, "{after:?} {through} {hit:?}");
            time
        };
        assert!(!oracle::valid_time(Some(i64::MIN), Some(i64::MIN), i64::MAX));
        assert!(!oracle::valid_time(Some(i64::MAX), None, 0));
        assert!(!oracle::next_time(Some(i64::MIN), Some(i64::MAX), i64::MAX));
        assert!(!oracle::consecutive_times(None, Some(0), Some(i64::MAX), i64::MAX));
        assert_eq!(oracle::check_instant(Some((&0, &3)), Some(i64::MIN), 0), (false, Some(0)));
        for case in oracle::time_cases() {
            let (after, through) = oracle::time_case(case);
            let time = first(after, through);
            let (end, start) = oracle::split_time(after, through);
            let left = first(after, end);
            let right = first(start, through);
            assert!(oracle::time_partition(time, left, right), "{case}");
            let (second_cut, clip) = oracle::instant_cuts(after, through, time);
            assert!(oracle::clipped_time(time, first(after, clip), first(second_cut, clip)), "{case}");
            let next = first(second_cut, through);
            let (third_cut, second_end) = oracle::instant_cuts(second_cut, through, next);
            assert!(oracle::second_time_clip(
                time, next, first(after, second_end), first(second_cut, second_end), first(third_cut, second_end),
            ), "{case}");
            let third = first(third_cut, through);
            let reverse = |hit| {
                assert!(oracle::reverse_instant(hit, through), "{case} {hit:?}");
                oracle::reverse_time(hit, after, through)
            };
            let last = reverse(times.range(..=through).next_back());
            assert!(oracle::time_last(time, next, third, last), "{case}");
            let previous = reverse(times.range(..=through).nth_back(1));
            assert!(oracle::time_penultimate(time, next, third, previous), "{case}");
            let earliest = reverse(times.range(..=through).nth_back(2));
            assert!(oracle::time_third_from_end(time, third, earliest), "{case}");
            let left_next = first(oracle::resume_after(after, left), end);
            assert!(oracle::time_second(next, left, left_next, right), "{case}");
            assert!(oracle::time_third(third, left_next, right), "{case}");
            let (fourth_cut, third_end) = oracle::instant_cuts(third_cut, through, third);
            assert!(oracle::third_instant_clip(
                next, third, first(third_cut, third_end), first(fourth_cut, third_end),
            ), "{case}");
            let fourth = first(fourth_cut, through);
            assert!(oracle::time_tail(after, through, third, fourth), "{case} {third:?} {fourth:?}");
            let hits = oracle::time_count(time, next, third, fourth);
            let rest = times.keys().filter(|&&k| oracle::valid_time(Some(k), second_cut, through)).count();
            assert!(oracle::time_resume_count(hits, time, rest));
            assert!(oracle::time_partition_sizes(
                hits, times.keys().filter(|&&k| oracle::valid_time(Some(k), after, end)).count(),
                times.keys().filter(|&&k| oracle::valid_time(Some(k), start, through)).count(), (left, right),
            ));
            assert!(oracle::instant_middle(hits, next, previous));
            assert!(oracle::time_reverse_pair(hits, time, next, last, previous), "{case}");
            let included = times.range(..=through).count();
            assert!(oracle::time_reverse_rank(
                times.len(), included, hits, times.keys().nth_back(oracle::suffix_length(times.len(), included)).copied(), last,
            ), "{case}");
            let excluded = after.map_or(0, |cut| times.range(..=cut).count());
            let mut ranked = times.range(..=through).skip(excluded);
            let at = oracle::hit_time(ranked.nth(1));
            assert!(oracle::second_instant_rank(excluded, included, next, at));
            assert!(oracle::instant_residue(hits, next, at, ranked.count()));
            let mut bounded = times.iter().filter(|(k, _)| oracle::valid_time(Some(**k), after, through));
            let mut reverse = bounded.clone();
            let observed = oracle::hit_time(reverse.next_back());
            let mut reverse = reverse.rev().peekable();
            assert!(oracle::instant_neighbors(
                hits, observed, oracle::hit_time(reverse.peek().copied()), previous,
            ));
            let mut minimum = None;
            let rest = reverse.enumerate().inspect(|(offset, entry)| {
                let current = *entry.0;
                let forward = times.range(..current).filter(|(k, _)| oracle::valid_time(Some(**k), after, through)).count();
                let pair = forward_pair(bounded.clone(), hits, forward, oracle::hit_time);
                let backward = reverse_pair(bounded.clone().map(|(time, _)| *time), hits, forward);
                assert!(oracle::instant_scan_step(
                    &mut minimum, observed, current, after, through,
                    (oracle::suffix_length(hits, 1), *offset, forward),
                    pair, backward,
                ));
            }).count();
            assert!(oracle::instant_minimum(after, through, hits, minimum, time));
            assert!(oracle::instant_cursor(
                after, through, hits, last, observed, rest,
            ));
            assert!(oracle::time_after_back(hits, time, next, last, (
                oracle::hit_time(bounded.next_back()), oracle::hit_time(bounded.next()), oracle::hit_time(bounded.next()),
            )));
            let mut window = times.range(..=through).skip(excluded);
            let _ = window.next();
            assert!(oracle::instant_suffix(hits, window.count(), next), "{case}");
            assert!(oracle::instant_window(
                excluded, included, hits, times.keys().take(included).last().copied(), last,
            ), "{case}");
            assert!(oracle::ranked_instant(
                excluded, included, times.range(..=clip).count(), times.keys().nth(excluded).copied(), time,
            ), "{case}");
            assert!(oracle::excluded_instants(after, excluded), "{case}");
            assert!(oracle::instant_rank(through, times.range(..=through).count()), "{case}");
            assert!(oracle::time_middle(hits, next, previous), "{case}");
            assert!(oracle::time_split_count(hits, left, left_next, right), "{case}");
            assert!(oracle::time_endpoints(hits, time, last), "{case}");
            assert!(oracle::reverse_time_count(hits, last, previous, earliest), "{case}");
            assert!(oracle::time_prefix(hits, time, next, third), "{case}");
            assert!(oracle::time_coverage(after, through, hits), "{case} {hits}");
            assert!(oracle::time_window(after, time, next, through));
            assert!(oracle::consecutive_times(after, time, next, through), "{time:?} {next:?} {through}");
        }
        assert!(oracle::instant_edges(first(None, i64::MIN), first(Some(i64::MIN), 0), first(Some(0), i64::MAX)));
        assert!(oracle::empty_cuts(first(Some(i64::MAX), i64::MAX), first(Some(0), i64::MIN)));
        assert!(!oracle::empty_cuts(Some(i64::MAX), None));
        assert!(!oracle::clipped_time(Some(0), Some(0), Some(0)));
    }

    #[test]
    fn a_standard_map_is_a_map() {
        assert!(!oracle::floor_cursor(1, 1, 1, Some((1, 7)), Some((1, 8)), 0));
        assert!(!oracle::singleton_residue(1, 1, 0, None, Some((1, 7)), 0));
        assert!(!oracle::rank_residue(usize::MAX, usize::MAX, true, 0));
        assert!(!oracle::singleton_floor(1, None, Some((1, 7))));
        assert!(!oracle::singleton_ceiling(1, Some((1, 7)), Some((1, 8))));
        assert!(!oracle::nth_balance(1, 0, Some(1), 1, 1));
        assert!(!oracle::write_from_ends(1, 2, Some((1, 2)), Some((2, 1))));
        assert!(!oracle::write_displacement(1, Some((0, 7)), Some(7)));
        assert!(!oracle::write_outer_frame(1, (None, Some((2, 7))), (None, Some((2, 8)))));
        assert!(!oracle::bounded_write(1, 2, (Some((2, 1)), Some((2, 1))), (0, 1), None));
        let (mut map, mut plain) = (BTreeMap::<u32, u32>::default(), Vec::new());
        let mut before = Vec::new();
        assert!(oracle::history_origin(oracle::standard_history_failure(&map, 1), true));
        assert!(!oracle::write_neighbors(0, 1, 2, None, Some(1), 1));
        let stale = oracle::stale_rows();
        let changed = BTreeMap::from(oracle::edited_rows());
        assert!(!oracle::captured_map(&BTreeMap::from(stale), &changed, 7, 2, changed.len()));
        assert!(!oracle::lookup_witness(Some((3, Some(8), Some(8)))));
        assert!(!oracle::edit_witness(Some((7, Some(9), Some(9), Some(9))), 3, None));
        let lookup = oracle::lookup_failure(&map, &stale);
        let lost = oracle::transition_failure(&map, &stale, &plain, 3, None);
        let missing = oracle::transition_failure(&map, &plain, &plain, 0, Some(1));
        assert!(oracle::lookup_witness(lookup));
        assert!(oracle::replay_lookup(&map, 3, Some(8), None));
        assert!(!oracle::replay_lookup(&map, 3, Some(8), Some(9)));
        assert!(oracle::replay_edit(&map, lost, 3, None));
        assert!(!oracle::replay_edit(&map, Some((7, Some(9), None, Some(9))), 3, None));
        assert!(!oracle::replay_table(&map, &stale, 3, Some(9), None).0);
        assert!(oracle::edit_witness(missing, 0, Some(1)));
        assert!(oracle::stale_lookup(lookup), "{lookup:?}");
        assert!(oracle::stale_transition(lost), "{lost:?}");
        assert!(oracle::missing_write(missing), "{missing:?}");
        assert!(!oracle::missing_write(lost));
        assert!(!oracle::stale_transition(missing));
        agrees_ascending(&map, &plain);
        for step in oracle::standard_map_steps() {
            let (key, snapshot) = oracle::map_step(step);
            assert!(oracle::standard_before_edit(&map, step, key), "{step} {key}");
            let saved = before.len();
            oracle::save_snapshot(&mut before, snapshot, || (map.clone(), plain.clone()));
            assert!(oracle::map_snapshot_check(
                step, snapshot, saved, before.len(), before.get(saved).is_some(),
            ), "{step}");
            if let Some((fork, _)) = before.get(saved) {
                assert!(oracle::captured_map(fork, &map, key, fork.len(), map.len()), "{step}");
            }
            let prior_size = map.len();
            let above = (std::ops::Bound::Excluded(key), std::ops::Bound::Unbounded);
            let neighbors = (
                oracle::copy_hit(map.range(..key).next_back()), oracle::copy_hit(map.range(above).next()),
            );
            let old_row = oracle::copy_hit(map.get_key_value(&key));
            let prefix = map.range(..=key).count();
            let displaced = map_replace(&mut map, key, step);
            assert!(oracle::edit_prefix(key, key, displaced, Some(step), (prefix, map.range(..=key).count())));
            assert!(oracle::write_displacement(key, old_row, displaced));
            assert!(oracle::write_from_ends(
                key, step, oracle::copy_hit(map.range(..=key).next_back()), oracle::copy_hit(map.range(key..).next()),
            ));
            assert!(oracle::write_outer_frame(key, neighbors, (
                oracle::copy_hit(map.range(..key).next_back()), oracle::copy_hit(map.range(above).next()),
            )));
            assert!(oracle::write_singleton(
                key, step, oracle::copy_hit(map.range(key..=key).next()), oracle::copy_hit(map.range(key..=key).nth(1)),
            ));
            let mut lower = map.range(..key);
            let mut upper = map.range((std::ops::Bound::Excluded(key), std::ops::Bound::Unbounded));
            assert!(oracle::write_rank(
                key, step, oracle::copy_hit(map.iter().nth(lower.clone().count())),
                oracle::copy_hit(map.iter().nth_back(upper.clone().count())),
            ));
            assert!(oracle::write_neighbors(
                lower.clone().count(), upper.clone().count(), map.len(),
                oracle::hit_key(lower.next_back()), oracle::hit_key(upper.next()), key,
            ));
            assert!(oracle::bounded_write(
                key, step, (oracle::copy_hit(map.range(key..).next()), oracle::copy_hit(map.range(..=key).next_back())),
                (prior_size, map.len()), displaced,
            ), "{step} {key}");
            assert!(oracle::standard_edit(&map, step, key, displaced, map.len()), "{step} {displaced:?}");
            let (matches, prior) = oracle::record_displacement(&map, &mut plain, key, displaced, step);
            if let Some((fork, _)) = before.get(saved) {
                assert!(oracle::map_fork(fork, &map, key, prior, Some(step)), "{step}");
                assert!(oracle::standard_fork_size(step, fork.len(), map.len()), "{step}");
                for probe in oracle::map_probes() {
                    assert!(oracle::standard_fork_probe(fork, &map, step, probe), "{step} {probe}");
                    assert!(oracle::map_frame(key, probe, oracle::read_value(fork, probe), oracle::read_value(&map, probe)));
                }
            }
            assert!(matches, "{step} prior={prior:?} displaced={displaced:?}");
            assert!(oracle::map_model(&plain, map.len()), "{step}");
            agrees_ascending(&map, &plain);
        }
        assert!(oracle::complete_map_history(oracle::standard_map_steps().end, before.len()));
        for key in oracle::map_probes() {
            assert!(oracle::final_standard_value(key, oracle::read_value(&map, key)), "{key}");
            let rank = map.range(..key).count();
            let mut lower = map.clone();
            let upper = lower.split_off(&key);
            assert!(oracle::split_payload_rank(
                rank, lower.len(), upper.len(), upper.values().next().copied(), map.values().nth(rank).copied(),
            ));
            assert!(oracle::split_payload(
                oracle::read_value(&map, key), lower.get(&key).copied(), upper.get(&key).copied(), map.get(&key).copied(),
            ));
            assert!(oracle::split_neighbors(
                key, oracle::hit_key(lower.last_key_value()), oracle::hit_key(upper.first_key_value()),
            ), "{key}");
            assert!(oracle::split_at_rank(
                map.len(), rank, lower.len(), upper.len(), oracle::hit_key(upper.first_key_value()), key,
            ), "{key}");
            assert!(oracle::rank_selection(
                key, oracle::read_value(&map, key), oracle::copy_hit(map.iter().nth(rank)),
            ), "{key}");
            assert!(oracle::standard_rank(
                key, rank, map.range(key..).skip(1).count(),
            ), "{key}");
            let ceiling = map.range(key..).next();
            let floor = map.range(..=key).next_back();
            assert!(oracle::standard_bracket(key, oracle::copy_hit(floor), oracle::copy_hit(ceiling)), "{key}");
            assert!(oracle::standard_ceiling(key, oracle::read_value(&map, key), oracle::copy_hit(ceiling)), "{key}");
            let prev = map.range(..key).next_back();
            assert!(oracle::split_seam(
                oracle::copy_hit(prev), oracle::copy_hit(ceiling),
                oracle::copy_hit(lower.last_key_value()), oracle::copy_hit(upper.first_key_value()),
            ));
            assert!(oracle::standard_predecessor(key, oracle::copy_hit(prev)), "{key}");
            let next = map.first_where(Some(&key), None, |_, _| true);
            assert!(oracle::standard_successor(key, oracle::copy_hit(next)), "{key}");
            let above = map.range((std::ops::Bound::Excluded(key), std::ops::Bound::Unbounded)).next();
            let reverse = map.range((std::ops::Bound::Excluded(key), std::ops::Bound::Unbounded)).count();
            assert!(oracle::split_ranks(rank, reverse, lower.len(), upper.len(), map.contains_key(&key)));
            assert!(oracle::rank_partition(map.len(), rank, reverse, map.contains_key(&key)), "{key}");
            assert!(oracle::reverse_rank(
                key, reverse, oracle::copy_hit(map.iter().nth_back(reverse)), oracle::read_value(&map, key),
            ), "{key}");
            assert!(oracle::successor_agreement(key, oracle::copy_hit(next), oracle::copy_hit(above)), "{key}");
            assert!(oracle::neighbor_span(key, oracle::hit_key(prev), oracle::hit_key(above)), "{key}");
        }
        for (index, (map, plain)) in before.iter().enumerate() {
            let end = oracle::map_snapshot_end(index);
            assert!(oracle::map_model(plain, map.len()));
            assert!(oracle::standard_size(end, map.len()), "{end}");
            assert!(oracle::history_origin(oracle::standard_history_failure(map, index), false), "{end}");
            agrees_ascending(map, plain);
        }
    }

    #[test]
    fn a_borrowed_key_is_the_key() {
        assert!(!oracle::borrowed_map_versions(Some(1), (Some(1), Some(1)), (Some(2), Some(1))));
        assert!(!oracle::alias_refusal_frame((Some(1), None), Some(2), None, true));
        assert!(!oracle::alias_reverse_read(Some(1), Some(1), false, false));
        assert!(!oracle::alias_take_frame(Some(1), Some(1), Some(2), Some(3)));
        let mut map = imbl::OrdMap::<String, u32>::new();
        let (one, other) = (String::from("one"), String::from("other"));
        change_one(&mut map, &one, |held| oracle::insert_one(held, ())).unwrap();
        let equal = one.clone();
        let (aliases, before) = oracle::alias_snapshot(&map, &&one, &&equal, &&other);
        assert!(aliases);
        let size = map.len();
        assert!(oracle::alias_state(before, size));
        let refused = change_one(&mut map, &equal, |held| oracle::try_insert(held, 2));
        assert!(oracle::alias_iteration(
            before.0, map.iter().next().map(|(_, v)| *v), map.iter().next_back().map(|(_, v)| *v),
            map.iter().nth(1).map(|(_, v)| *v),
        ));
        assert!(oracle::alias_refusal_frame(
            before, map.get(&equal).copied(), map.get(&other).copied(), refused.is_err(),
        ));
        assert!(oracle::alias_refusal(before.0, refused));
        assert!(oracle::alias_size(size, map.len(), refused.is_err()));
        assert!(!oracle::alias_size(size, 2, true));
        assert!(!oracle::alias_refusal(before.0, Err(2)));
        let result = change_one(&mut map, &equal, |held| oracle::insert_one(held, "taken"));
        assert!(oracle::refused_alias(
            &map, &&one, &&equal, &&other, before, result == Err("taken"),
        ), "{result:?}");
        let mut snapshot = map.clone();
        Edited::set(&mut map, &equal, 2);
        let mut saved_rows = snapshot.iter();
        let mut live_rows = map.iter();
        assert!(oracle::alias_reverse_read(
            saved_rows.next_back().map(|(_, v)| *v), live_rows.next_back().map(|(_, v)| *v),
            saved_rows.next().is_some(), live_rows.next().is_some(),
        ));
        assert!(oracle::borrowed_map_versions(
            before.0, (snapshot.get(&one).copied(), snapshot.get(&equal).copied()),
            (map.get(&one).copied(), map.get(&equal).copied()),
        ));
        assert!(oracle::alias_suffix(
            snapshot.iter().rev().take_while(|(k, _)| *k >= &one).count(),
            map.iter().rev().take_while(|(k, _)| *k >= &equal).count(), map.len(),
        ));
        assert!(oracle::alias_rank(
            snapshot.iter().take_while(|(k, _)| *k < &equal).count(),
            map.iter().take_while(|(k, _)| *k < &one).count(),
            snapshot.get(&one).copied(), map.get(&equal).copied(),
        ));
        assert!(oracle::overwritten_alias(&map, &&one, &&equal, &&other, map.len(), 2));
        assert!(oracle::borrowed_alias(&snapshot, &&one, &&equal, &&other));
        assert!(!oracle::overwritten_alias(&snapshot, &&one, &&equal, &&other, snapshot.len(), 2));
        Edited::set(&mut map, &other, 3);
        assert!(oracle::alias_sorted_values(
            map.iter().next().map(|(_, v)| *v), map.iter().next_back().map(|(_, v)| *v),
            map.iter().nth(2).map(|(_, v)| *v),
        ));
        assert!(oracle::alias_endpoints(
            map.len(), map.iter().next().map(|(_, v)| *v), map.iter().next_back().map(|(_, v)| *v),
            map.get(&equal).copied(), map.get(&other).copied(),
        ));
        let below = map.iter().take_while(|(k, _)| *k < &equal).count();
        assert!(oracle::alias_position(
            below, map.iter().rev().take_while(|(k, _)| *k >= &one).count(), map.len(),
            map.iter().nth(below).map(|(_, v)| *v), map.get(&one).copied(),
        ));
        assert!(oracle::split_alias(&map, &&one, &&equal, &&other, map.len()));
        Edited::set(&mut map, &one, 1);
        assert!(oracle::alias_restored(&map, &&one, &&equal, &&other, map.len()));
        let taken = Rows::take(&mut map, &equal);
        assert!(oracle::alias_take_frame(
            taken, snapshot.get(&one).copied(), map.iter().next().map(|(_, v)| *v),
            map.iter().next_back().map(|(_, v)| *v),
        ));
        assert!(oracle::alias_removed(
            taken, map.len(), map.contains_key(&one), map.contains_key(&equal), map.get(&other).copied(),
        ));
        let again = Rows::take(&mut map, &one);
        assert!(oracle::repeated_take(again, map.len(), map.get(&other).copied()));
        let last = Rows::take(&mut map, &other);
        assert!(oracle::alias_drained(last, map.len(), map.get(&one).copied(), map.get(&equal).copied()));
        let inserted = change_one(&mut map, &equal, |held| oracle::try_insert(held, 4));
        assert!(oracle::alias_reinserted(
            inserted.is_ok(), map.len(), map.get(&one).copied(), map.get(&equal).copied(), snapshot.get(&one).copied(),
        ));
        assert!(oracle::borrowed_alias(&snapshot, &&one, &&equal, &&other));
        let taken = Rows::take(&mut snapshot, &equal);
        assert!(oracle::alias_fork(taken, snapshot.len(), map.get(&one).copied(), map.get(&equal).copied()));
        let removed = Rows::take(&mut map, &one);
        assert!(oracle::alias_final_take(removed, map.len(), map.get(&equal).copied(), snapshot.get(&one).copied()));
        Edited::set(&mut map, &one, 5);
        Edited::set(&mut snapshot, &equal, 6);
        assert!(oracle::alias_diverged(
            map.get(&equal).copied(), snapshot.get(&one).copied(), map.len(), snapshot.len(),
        ));
        let mut fork = snapshot.clone();
        let old = fork.insert(equal.clone(), 7);
        assert!(oracle::alias_versions(
            fork.get(&equal).copied(), snapshot.get(&one).copied(), map.get(&equal).copied(), fork.get(&other).copied(),
        ));
        assert!(oracle::alias_exchange(old, fork.get(&one).copied(), snapshot.get(&equal).copied(), fork.len()));
        let taken = Rows::take(&mut map, &equal);
        assert!(oracle::alias_take_after_split(taken, snapshot.get(&equal).copied(), map.get(&one).copied()));
        let removed = Rows::take(&mut snapshot, &one);
        let repeated = Rows::take(&mut snapshot, &equal);
        assert!(oracle::alias_fork_drained(removed, repeated, map.len(), snapshot.len()));
        let original = fork.get(&one).copied();
        let alias = fork.get(&equal).copied();
        let taken = Rows::take(&mut fork, &equal);
        assert!(oracle::alias_survivor(original, alias, taken, fork.len()));
        let old = fork.insert(one.clone(), 8);
        assert!(oracle::alias_reuse(
            old, fork.get(&equal).copied(), map.contains_key(&equal), snapshot.contains_key(&one),
        ));
        let first = Rows::take(&mut fork, &one);
        let second = Rows::take(&mut fork, &equal);
        assert!(oracle::reused_alias_take(first, second, fork.len()));
        Edited::set(&mut fork, &one, 8);
        let saved = fork.clone();
        let previous = fork.insert(equal.clone(), 9);
        assert!(oracle::alias_overwrite(
            previous, fork.get(&one).copied(), saved.get(&equal).copied(), fork.len(),
        ));
    }

    fn a_set_is_a_list<S: Members<u32> + Default + Clone>(
        holds: impl Fn(&S, u32) -> bool, size: impl Fn(&S) -> usize,
    )
    where
        for<'a> &'a S: IntoIterator<Item = &'a u32>,
        for<'a> <&'a S as IntoIterator>::IntoIter: DoubleEndedIterator,
    {
        let check_walk = |set: &S, plain: &[u32]| {
            assert!(oracle::set_boundary(holds(set, 11), holds(set, 12), holds(set, u32::MAX)));
            let front: Vec<_> = set.into_iter().copied().collect();
            let back: Vec<_> = set.into_iter().rev().copied().collect();
            assert!(oracle::sentinel_order(&front, &back));
            assert!(oracle::set_walk(plain, &front, &back), "{plain:?} {front:?} {back:?}");
            for skip in 0..=front.len() {
                assert!(oracle::cut_hints(
                    front.len(), skip, set.into_iter().take(skip).size_hint(), set.into_iter().skip(skip).size_hint(),
                ));
                assert!(oracle::prefix_ends(
                    front.len(), skip, set.into_iter().take(skip).next().copied(),
                    set.into_iter().take(skip).last().copied(),
                ));
                assert!(oracle::split_count(
                    front.len(), skip, set.into_iter().rev().take(skip).count(), set.into_iter().rev().skip(skip).count(),
                ));
                let mut forward = set.into_iter();
                let mut reverse = set.into_iter();
                let left = forward.nth(skip).copied();
                let right = reverse.nth_back(skip).copied();
                let suffix = || set.into_iter().skip(skip);
                assert!(oracle::cursor_ends(
                    front.len(), skip, suffix().next().copied(), suffix().last().copied(),
                ));
                let middle = || set.into_iter().take(oracle::suffix_length(front.len(), skip)).skip(skip);
                let mirrored = || set.into_iter().rev().take(oracle::suffix_length(front.len(), skip)).skip(skip);
                assert!(oracle::middle_count(front.len(), skip, middle().count()));
                assert!(oracle::middle_mirror(
                    middle().next().copied(), middle().last().copied(),
                    mirrored().next().copied(), mirrored().last().copied(),
                ));
                assert!(oracle::cursor_middle(
                    front.len(), skip, middle().next().copied(), middle().last().copied(),
                ));
                let mut low_tail = set.into_iter();
                let mut high_tail = set.into_iter();
                let _ = low_tail.nth(skip);
                let _ = high_tail.nth_back(skip);
                assert!(oracle::nth_balance(
                    front.len(), skip, left, low_tail.count(), high_tail.count(),
                ));
                assert!(oracle::set_cut_extents(front.len(), skip, left, right));
                assert!(oracle::set_reverse_position(&front, skip, right));
                assert!(oracle::reverse_cut_order(skip, front.len(), set.into_iter().rev().take(skip).last().copied(), right));
                let successor = set.into_iter().skip(skip).nth(1).copied();
                let predecessor = set.into_iter().rev().skip(skip).nth(1).copied();
                assert!(oracle::skip_gap(front.len(), skip, left, successor));
                assert!(oracle::neighbor_keys(left, successor, true));
                assert!(oracle::neighbor_keys(right, predecessor, false));
                assert!(oracle::reverse_neighbor(front.len(), skip, right, predecessor));
                let suffix = oracle::suffix_length(front.len(), skip);
                assert!(oracle::cursor_interior(
                    front.len(), skip, set.into_iter().take(suffix).skip(skip).count(),
                    set.into_iter().rev().take(suffix).skip(skip).count(),
                ));
                assert!(oracle::mirrored_boundary(
                    front.len(), skip, set.into_iter().take(skip).last().copied(), left,
                    (set.into_iter().rev().nth(suffix).copied(), set.into_iter().rev().take(suffix).last().copied()),
                ), "{skip} {front:?}");
                assert!(oracle::set_skip(&front, skip, left, right), "{skip} {front:?}");
                let mut low = set.into_iter();
                let mut high = set.into_iter();
                let _ = low.next_back();
                let _ = high.next();
                assert!(oracle::set_trimmed(
                    &front, skip, low.nth(skip).copied(), high.nth_back(skip).copied(),
                ), "{skip} {front:?}");
                assert!(oracle::set_successors(
                    &front, skip, successor, predecessor,
                ), "{skip} {front:?}");
                assert!(oracle::skip_order(front.len(), skip, left, right));
                assert!(oracle::set_double_skip(
                    &front, skip, set.into_iter().skip(skip).nth(skip).copied(),
                    set.into_iter().rev().skip(skip).nth(skip).copied(),
                ), "{skip} {front:?}");
                assert!(oracle::set_prefix(
                    &front, skip, set.into_iter().take(skip).last().copied(),
                    set.into_iter().rev().take(skip).last().copied(),
                ), "{skip} {front:?}");
                let mut up = set.into_iter();
                let mut down = set.into_iter();
                let _ = up.nth(skip);
                let _ = down.nth_back(skip);
                assert!(oracle::set_cross(
                    &front, skip, up.nth_back(skip).copied(), down.nth(skip).copied(),
                ), "{skip} {front:?}");
                assert!(oracle::cross_hints(front.len(), skip, up.size_hint(), down.size_hint()));
                assert!(oracle::cross_count(front.len(), skip, up.count(), down.count()));
                let (used, endpoints, consumed) = oracle::walk_consumption(front.len(), skip);
                assert!(oracle::skip_progress(front.len(), skip, used, endpoints, consumed));
                assert!(oracle::walk_hints(front.len(), used, forward.size_hint(), reverse.size_hint()));
                assert!(oracle::set_after_skip(
                    &front, skip, forward.next_back().copied(), reverse.next().copied(),
                ), "{skip} {front:?}");
                assert!(oracle::set_inner_skip(
                    &front, skip, forward.next().copied(), reverse.next_back().copied(),
                ), "{skip} {front:?}");
                assert!(oracle::walk_hints(front.len(), endpoints, forward.size_hint(), reverse.size_hint()));
                assert!(oracle::set_remainder(
                    &front, skip, forward.next().copied(), reverse.next_back().copied(),
                ), "{skip} {front:?}");
                assert!(oracle::walk_hints(front.len(), consumed, forward.size_hint(), reverse.size_hint()));
                assert!(oracle::walk_balance(front.len(), consumed, forward.count(), reverse.count()));
                assert!(oracle::set_tail(
                    &front, skip, set.into_iter().skip(skip).last().copied(),
                    set.into_iter().rev().skip(skip).last().copied(),
                ), "{skip} {front:?}");
            }
            let mut mixed = set.into_iter();
            let mut mirrored = set.into_iter().rev();
            for turn in 0..front.len() {
                let hints = (mixed.size_hint(), mirrored.size_hint());
                let (item, opposite) = if oracle::from_back(turn) {
                    (mixed.next_back(), mirrored.next_back())
                } else {
                    (mixed.next(), mirrored.next())
                };
                assert!(oracle::set_meeting(front.len(), turn, item.copied(), opposite.copied()));
                assert!(oracle::mixed_cursor_step(front.len(), turn, hints, (mixed.size_hint(), mirrored.size_hint())));
                assert!(oracle::opposed_keys(front.len(), turn, item.copied(), opposite.copied()));
                assert!(oracle::mixed_set_pair(&front, turn, item.copied(), opposite.copied()), "{turn} {front:?}");
            }
            assert!(oracle::mixed_done(mirrored.next(), mirrored.next_back(), mirrored.size_hint()));
            assert!(oracle::walk_hints(front.len(), front.len(), mixed.size_hint(), mirrored.size_hint()));
            assert!(oracle::mixed_done(mixed.next(), mixed.next_back(), mixed.size_hint()));
        };
        assert!(!oracle::set_snapshot_probe(0, 11, false, false));
        assert!(!oracle::sentinel_order(&[0, 11], &[0, 11]));
        assert!(!oracle::captured_set(1, 1, false, false, false));
        assert!(!oracle::mirror_set_turn(&[0, 11], 0, Some(0)));
        assert!(!oracle::set_cross(&[0, 11], 0, Some(0), Some(11)));
        assert!(!oracle::set_skip(&[0, 11], 2, None, Some(0)));
        assert!(!oracle::set_walk(&[11, 0], &[0, 11], &[11]));
        assert!(!oracle::set_walk(&[11, 0], &[11, 0], &[0, 11]));
        assert!(!oracle::set_walk(&[11, 0], &[0, 11], &[0, 11]));
        let (mut set, mut plain) = (S::default(), Vec::<u32>::new());
        assert_eq!(oracle::invalid_set_slot(&[11, 0, 0, 12]), Some(2));
        assert!(!oracle::set_model(&[11, 12], 2));
        assert!(oracle::seed_sentinel(&mut set, &mut plain));
        assert!(!oracle::record_set_step(&mut plain.clone(), 0, true, false, true));
        assert!(!oracle::record_set_step(&mut plain.clone(), 0, false, false, false));
        let mut before = Vec::new();
        for step in oracle::set_steps() {
            let (item, removing, snapshot) = oracle::set_step(step);
            let saved = before.len();
            oracle::save_snapshot(&mut before, snapshot, || (set.clone(), plain.clone()));
            assert!(oracle::set_snapshot_check(
                step, snapshot, saved, before.len(), before.get(saved).is_some(),
            ), "{step}");
            if let Some((fork, _)) = before.get(saved) {
                assert!(oracle::captured_set(
                    size(fork), size(&set), holds(fork, item), holds(&set, item), holds(fork, 11),
                ), "{step}");
            }
            let prior = plain.clone();
            let present = holds(&set, item);
            assert!(oracle::set_before_edit(&prior, step, item, present), "{step} {item}");
            let old_size = size(&set);
            let rank = |s: &S, inclusive| {
                s.into_iter().take_while(|&&k| oracle::rank_prefix(k, item, inclusive)).count()
            };
            let below = rank(&set, false);
            let through = rank(&set, true);
            let changed = oracle::apply_set_step(&mut set, step);
            assert!(oracle::set_suffix_frame(old_size, through, size(&set), rank(&set, true)), "{step}");
            assert!(oracle::set_edit_position(
                item, removing, (&set).into_iter().nth(below).copied(), (&set).into_iter().take(below).last().copied(),
            ));
            assert!(oracle::edit_ranks(
                below, rank(&set, false), through, rank(&set, true), present, removing,
            ), "{step} {item}");
            assert!(oracle::membership_transition(present, removing, changed, holds(&set, item)), "{step}");
            assert!(oracle::set_write(step, old_size, size(&set), changed), "{step} {changed}");
            assert!(oracle::record_set_step(
                &mut plain, step, changed, holds(&set, item), holds(&set, 11),
            ), "{step}");
            assert!(oracle::set_model(&plain, size(&set)));
            if let Some((fork, _)) = before.get(saved) {
                assert!(oracle::set_fork(&prior, &plain, item, holds(fork, item), holds(&set, item)), "{step}");
                assert!(oracle::set_fork_size(size(fork), old_size, size(&set), holds(fork, item), removing), "{step}");
                for probe in oracle::set_probes() {
                    assert!(oracle::set_snapshot_probe(step, probe, holds(fork, probe), holds(&set, probe)),
                        "{step} {probe}");
                }
            }
            check_walk(&set, &plain);
            for probe in oracle::set_probes() {
                let actual = holds(&set, probe);
                assert!(oracle::scheduled_probe(&prior, &plain, probe, step, actual),
                    "{probe} model={plain:?} actual={actual}");
            }
        }
        assert!(oracle::complete_set_history(oracle::set_steps().end, before.len()));
        for (index, (set, plain)) in before.into_iter().enumerate() {
            let end = oracle::set_snapshot_end(index);
            assert!(oracle::set_model(&plain, size(&set)));
            check_walk(&set, &plain);
            for item in oracle::set_probes() {
                assert!(oracle::set_history_item(&plain, index, item, holds(&set, item)), "{end} {item}");
            }
        }
    }

    /// The sets that take a borrowed item, alone or behind a number, hold what the plain list holds.
    fn a_borrowed_item_is_the_item<S, Pairs>(
        holds: impl Fn(&S, &String) -> bool, size: impl Fn(&S) -> usize,
        pair_holds: impl Fn(&Pairs, u8, &String) -> bool, pair_size: impl Fn(&Pairs) -> usize,
    )
    where
        S: for<'t> Members<&'t String> + Default,
        Pairs: for<'t> Members<(u8, &'t String)> + Default,
    {
        let (mut set, mut pairs) = (S::default(), Pairs::default());
        let (one, other) = (String::from("one"), String::from("other"));
        assert!(oracle::check_duplicate(&mut set, &one));
        assert!(oracle::borrowed_singleton(size(&set), holds(&set, &one), holds(&set, &other)));
        assert!(oracle::remove_selected(&mut set, &&other, &&one));
        assert!(oracle::borrowed_empty(size(&set), holds(&set, &one), holds(&set, &other)));
        assert!(oracle::reinsert_removed(&mut set, &one));
        assert!(oracle::borrowed_empty(size(&set), holds(&set, &one), holds(&set, &other)));
        assert!(oracle::seed_three(&mut pairs, (1, &one), (2, &one), (1, &other)));
        assert!(oracle::seeded_pairs(
            pair_size(&pairs),
            pair_holds(&pairs, 1, &one), pair_holds(&pairs, 2, &one),
            pair_holds(&pairs, 1, &other), pair_holds(&pairs, 2, &other),
        ));
        let equal = one.clone();
        assert!(oracle::alias_pairs(
            pair_holds(&pairs, 1, &one), pair_holds(&pairs, 1, &equal),
            pair_holds(&pairs, 2, &one), pair_holds(&pairs, 2, &equal),
        ));
        let seeded = pair_size(&pairs);
        assert!(!oracle::borrowed_tag_extent(3, (true, true), (true, true), (true, false), (false, true)));
        let extent = |pairs: &Pairs| {
            oracle::borrowed_tag_extent(
                pair_size(pairs),
                (pair_holds(pairs, 1, &equal), pair_holds(pairs, 2, &equal)),
                (pair_holds(pairs, 1, &one), pair_holds(pairs, 2, &one)),
                (pair_holds(pairs, 1, &other), pair_holds(pairs, 2, &other)),
                (pair_holds(pairs, 3, &equal), pair_holds(pairs, 3, &other)),
            )
        };
        assert!(extent(&pairs));
        let added = pairs.enter((2, &equal));
        assert!(oracle::tag_delta(seeded, pair_size(&pairs), added, true));
        assert!(extent(&pairs));
        assert!(oracle::repeated_pair(
            added, pair_size(&pairs), pair_holds(&pairs, 1, &one), pair_holds(&pairs, 2, &one),
            pair_holds(&pairs, 1, &other), pair_holds(&pairs, 2, &other),
        ));
        let removed = pairs.leave(&(3, &equal));
        assert!(oracle::tag_delta(seeded, pair_size(&pairs), removed, false));
        assert!(extent(&pairs));
        assert!(oracle::absent_tag(
            removed, pair_size(&pairs), pair_holds(&pairs, 1, &one), pair_holds(&pairs, 2, &one),
        ));
        assert!(oracle::remove_existing(&mut pairs, (1, &equal)));
        assert!(oracle::tag_alias_sibling(
            pair_holds(&pairs, 1, &equal), pair_holds(&pairs, 1, &other),
            pair_holds(&pairs, 2, &equal), pair_holds(&pairs, 2, &other),
            (pair_holds(&pairs, 3, &equal), pair_holds(&pairs, 3, &other)),
        ));
        assert!(oracle::tag_delta(seeded, pair_size(&pairs), true, false));
        assert!(oracle::tag_removal(
            seeded, pair_size(&pairs), pair_holds(&pairs, 1, &one),
            pair_holds(&pairs, 1, &equal), pair_holds(&pairs, 2, &equal),
        ));
        assert!(extent(&pairs));
        assert!(oracle::removed_alias(
            seeded, pair_size(&pairs), pair_holds(&pairs, 1, &one), pair_holds(&pairs, 1, &equal),
        ));
        assert!(oracle::alias_partition(
            pair_holds(&pairs, 1, &equal), pair_holds(&pairs, 2, &equal),
            pair_holds(&pairs, 1, &other), pair_holds(&pairs, 2, &other),
        ));
        assert!(oracle::borrowed_pair_fork(
            pair_size(&pairs),
            pair_holds(&pairs, 1, &one), pair_holds(&pairs, 2, &one),
            pair_holds(&pairs, 1, &other), pair_holds(&pairs, 2, &other),
        ));
        assert!(oracle::remove_once(&mut pairs, &(2, &equal), &(2, &one)));
        assert!(extent(&pairs));
        assert!(oracle::borrowed_last_pair(
            pair_size(&pairs),
            pair_holds(&pairs, 1, &one), pair_holds(&pairs, 2, &one),
            pair_holds(&pairs, 1, &other), pair_holds(&pairs, 2, &other),
        ));
        assert!(oracle::finish_pairs(&mut pairs, (2, &other), (1, &other)));
        assert!(oracle::cleared_pairs(
            pair_size(&pairs),
            pair_holds(&pairs, 1, &one), pair_holds(&pairs, 2, &one),
            pair_holds(&pairs, 1, &other), pair_holds(&pairs, 2, &other),
        ));
        assert!(oracle::check_duplicate(&mut pairs, (1, &equal)));
        assert!(oracle::restored_pair(
            pair_size(&pairs), pair_holds(&pairs, 1, &one), pair_holds(&pairs, 1, &equal),
            pair_holds(&pairs, 2, &one), pair_holds(&pairs, 1, &other),
        ));
        assert!(oracle::check_duplicate(&mut pairs, (2, &other)));
        assert!(oracle::diagonal_pairs(
            pair_size(&pairs), pair_holds(&pairs, 1, &one), pair_holds(&pairs, 2, &equal),
            pair_holds(&pairs, 1, &other), pair_holds(&pairs, 2, &other),
        ));
        assert!(oracle::remove_once(&mut pairs, &(1, &one), &(1, &equal)));
        assert!(oracle::pair_survivor(
            pair_size(&pairs), pair_holds(&pairs, 1, &one), pair_holds(&pairs, 1, &equal),
            pair_holds(&pairs, 1, &other), pair_holds(&pairs, 2, &other),
        ));
        let removed = oracle::check_removal(&mut pairs, &(2, &other));
        assert!(oracle::pair_drained(
            removed, pair_size(&pairs), pair_holds(&pairs, 1, &one),
            pair_holds(&pairs, 1, &equal), pair_holds(&pairs, 2, &other),
        ));
        let added = pairs.enter((2, &equal));
        assert!(oracle::pair_reinserted(
            added, pair_size(&pairs), pair_holds(&pairs, 2, &one), pair_holds(&pairs, 2, &equal),
            pair_holds(&pairs, 1, &one), pair_holds(&pairs, 2, &other),
        ));
        let added = pairs.enter((1, &one));
        let removed = pairs.leave(&(2, &one));
        assert!(oracle::pair_retag(
            added, removed, pair_size(&pairs), pair_holds(&pairs, 1, &equal), pair_holds(&pairs, 2, &equal),
        ));
        let removed = pairs.leave(&(2, &equal));
        assert!(oracle::retired_tag(
            removed, pair_size(&pairs), pair_holds(&pairs, 1, &one),
            pair_holds(&pairs, 1, &equal), pair_holds(&pairs, 1, &other),
        ));
        let removed = pairs.leave(&(1, &equal));
        let repeated = pairs.leave(&(1, &one));
        assert!(oracle::last_tag_removed(
            removed, repeated, pair_size(&pairs), pair_holds(&pairs, 1, &one), pair_holds(&pairs, 1, &equal),
        ));
        let added = pairs.enter((2, &equal));
        let duplicate = pairs.enter((2, &one));
        assert!(oracle::tag_reuse(
            added, duplicate, pair_size(&pairs), pair_holds(&pairs, 2, &one), pair_holds(&pairs, 1, &one),
        ));
        let removed = pairs.leave(&(2, &one));
        let repeated = pairs.leave(&(2, &equal));
        assert!(oracle::tag_drained(removed, repeated, pair_size(&pairs), pair_holds(&pairs, 2, &equal)));
        let inserted = pairs.enter((u8::MAX, &one));
        let removed = pairs.leave(&(0, &equal));
        assert!(oracle::tag_boundary(
            inserted, removed, pair_holds(&pairs, u8::MAX, &equal), pair_holds(&pairs, 0, &one), pair_size(&pairs),
        ));
        let added = pairs.enter((0, &equal));
        assert!(oracle::tag_coexist(
            added, pair_holds(&pairs, 0, &one), pair_holds(&pairs, u8::MAX, &equal), pair_size(&pairs),
        ));
        let removed = pairs.leave(&(u8::MAX, &equal));
        assert!(oracle::tag_unlink(
            removed, pair_holds(&pairs, 0, &one), pair_holds(&pairs, u8::MAX, &one), pair_size(&pairs),
        ));
        let removed = pairs.leave(&(0, &one));
        let added = pairs.enter((u8::MAX, &equal));
        assert!(oracle::tag_swap(
            removed, added, pair_holds(&pairs, 0, &equal), pair_holds(&pairs, u8::MAX, &one), pair_size(&pairs),
        ));
        let removed = pairs.leave(&(u8::MAX, &one));
        let repeated = pairs.leave(&(u8::MAX, &equal));
        assert!(oracle::final_tag_take(removed, repeated, pair_holds(&pairs, u8::MAX, &one), pair_size(&pairs)));
        let added = pairs.enter((u8::MAX, &one));
        assert!(oracle::tag_reentry(
            added, pair_size(&pairs), pair_holds(&pairs, u8::MAX, &one),
            pair_holds(&pairs, u8::MAX, &equal), pair_holds(&pairs, u8::MAX, &other),
        ));
        let added = pairs.enter((u8::MAX, &other));
        let removed = pairs.leave(&(u8::MAX, &equal));
        assert!(oracle::tag_siblings(
            added, removed, pair_holds(&pairs, u8::MAX, &one), pair_holds(&pairs, u8::MAX, &other), pair_size(&pairs),
        ));
    }

    #[test]
    fn a_borrowed_item_is_the_item_in_both_sets() {
        assert!(!oracle::borrowed_union_partition(1, 1, 2, 1));
        assert!(!oracle::borrowed_union_sources(true, true, true));
        assert!(!oracle::borrowed_reverse_union(true, true, 1));
        assert!(!oracle::tagged_members(1, (true, false), (false, true), false, false, false));
        assert!(!oracle::tag_alias_frame(true, false, true, true, false));
        assert!(!oracle::borrowed_singleton(2, true, false));
        assert!(!oracle::borrowed_union_size(false, 1, 1, 1));
        assert!(!oracle::tag_reentry(true, 1, true, true, true));
        assert!(!oracle::borrowed_displacement(1, 1, true, false));
        assert!(!oracle::union_extent(1, 1, 1, 2));
        assert!(!oracle::tag_extent(1, true, true, false));
        assert!(!oracle::borrowed_empty(1, false, false));
        assert!(!oracle::borrowed_pair_fork(3, false, true, true, false));
        assert!(!oracle::borrowed_last_pair(2, false, false, true, false));
        assert!(!oracle::restored_pair(1, true, false, false, false));
        assert!(!oracle::reused_group(true, false, 1, true, true));
        a_borrowed_item_is_the_item::<imbl::OrdSet<String>, imbl::OrdSet<(u8, String)>>(
            |set, item| set.contains(item), |set| set.len(),
            |pairs, number, item| pairs.contains(&(number, item.clone())), |pairs| pairs.len(),
        );
        a_borrowed_item_is_the_item::<BTreeSet<String>, BTreeSet<(u8, String)>>(
            |set, item| Asked::holds(set, &item), |set| set.len(),
            |pairs, number, item| Asked::holds(pairs, &(number, item)), |pairs| pairs.len(),
        );
        let (mut group, empty) = oracle::new_group::<&String, imbl::OrdSet<String>>();
        let displaced = group.insert(String::from("one"));
        assert!(oracle::group_insert(empty, displaced.is_some(), group.len(), EmptyGroup::<&String>::is_none(&group)));
        let one = String::from("one");
        let other = String::from("other");
        let before = group.len();
        let displaced = group.insert(one.clone());
        assert!(oracle::borrowed_displacement(
            before, group.len(), displaced.is_some(), displaced.as_ref() == Some(&one),
        ));
        assert!(oracle::group_displacement(
            displaced.is_some(), group.len(), group.contains(&one), group.contains(&other),
        ));
        let (mut single, states) = oracle::start_group::<&String, imbl::OrdSet<String>>(&one);
        assert!(oracle::first_group_member(states, single.contains(&one)));
        let first_size = single.len();
        let mut saved = single.clone();
        let repeated = oracle::repeat_in_group(&mut single, &one);
        let repeated_size = single.len();
        assert!(oracle::repeated_member(repeated, single.contains(&one), EmptyGroup::<&String>::is_none(&single)));
        let removed = oracle::check_removal(&mut single, &&one);
        assert!(oracle::group_sizes(first_size, repeated_size, single.len()));
        assert!(oracle::last_member_removed(removed, single.contains(&one), EmptyGroup::<&String>::is_none(&single)));
        let (added, empty) = oracle::enter_and_check_empty(&mut single, &other);
        assert!(oracle::reused_group(added, empty, single.len(), single.contains(&other), single.contains(&one)));
        let union = saved.clone().union(single.clone());
        assert!(oracle::borrowed_union_sources(saved.contains(&one), single.contains(&one), union.contains(&one)));
        assert!(oracle::borrowed_union_partition(
            saved.len(), single.len(), union.len(), saved.iter().filter(|k| single.contains(*k)).count(),
        ));
        assert!(oracle::borrowed_union_sources(saved.contains(&other), single.contains(&other), union.contains(&other)));
        let mut reverse = union.iter();
        assert!(oracle::borrowed_reverse_union(
            reverse.next_back() == Some(&other), reverse.next() == Some(&one), reverse.count(),
        ));
        assert!(oracle::borrowed_union_order(
            union.iter().next() == Some(&one), union.iter().next_back() == Some(&other), union.iter().nth(2).is_some(),
        ));
        assert!(oracle::alias_union(union.len(), union.contains(&one), union.contains(&other), saved == single));
        assert!(oracle::borrowed_union_size(saved == single, saved.len(), single.len(), union.len()));
        assert!(oracle::group_isolation(
            saved.contains(&one), single.contains(&one), saved.contains(&other), single.contains(&other),
        ));
        let removed = oracle::check_removal(&mut single, &&other);
        assert!(oracle::group_restored(
            removed, EmptyGroup::<&String>::is_none(&single), single.len(), single.contains(&one), single.contains(&other),
        ));
        let (added, empty) = oracle::enter_and_check_empty(&mut single, &one);
        assert!(oracle::group_reentered(added, empty, single.len(), single.contains(&one), single.contains(&other)));
        assert!(oracle::group_fork(
            saved.len(), saved.contains(&one), saved.contains(&other), EmptyGroup::<&String>::is_none(&saved),
        ));
        let removed = oracle::check_removal(&mut saved, &&one);
        assert!(oracle::group_detached(
            removed, saved.len(), single.len(), saved.contains(&one), single.contains(&one),
        ));
        let (added, empty) = oracle::enter_and_check_empty(&mut saved, &other);
        assert!(oracle::group_refilled(
            added, empty, saved.contains(&other), single.contains(&one), single.contains(&other),
        ));
        let removed = Members::leave(&mut saved, &&one);
        assert!(oracle::group_missed_removal(
            removed, saved.len(), single.len(), saved.contains(&other), single.contains(&one),
        ));
        let live_added = Members::enter(&mut single, &other);
        let saved_added = Members::enter(&mut saved, &one);
        assert!(oracle::group_converged(
            live_added, saved_added, single.len(), saved.len(), single.contains(&other), saved.contains(&one),
        ));
        let removed = Members::leave(&mut single, &&other);
        assert!(oracle::group_split(
            removed, single.contains(&other), saved.contains(&other), single.len(), saved.len(),
        ));
        let live_only = single.iter().filter(|item| oracle::fork_filter(saved.contains(*item), true)).count();
        let saved_only = saved.iter().filter(|item| oracle::fork_filter(single.contains(*item), true)).count();
        let common = single.iter().filter(|item| oracle::fork_filter(saved.contains(*item), false)).count();
        let union = single.clone().union(saved.clone()).len();
        assert!(oracle::fork_counts(single.len(), saved.len(), live_only, saved_only, common, union));
        assert!(oracle::group_difference(single == saved, live_only, saved_only));
        let distinct = single.iter().chain(saved.iter())
            .filter(|k| oracle::exclusive_member(single.contains(*k), saved.contains(*k))).count();
        assert!(oracle::fork_symmetric_difference(single.len(), saved.len(), common, distinct));
        let removed = Members::leave(&mut saved, &&other);
        assert!(oracle::group_rejoined(
            removed, single.len(), saved.len(), saved.contains(&one), saved.contains(&other),
        ));
        let live_only = single.iter().filter(|item| oracle::fork_filter(saved.contains(*item), true)).count();
        let saved_only = saved.iter().filter(|item| oracle::fork_filter(single.contains(*item), true)).count();
        let common = single.iter().filter(|item| oracle::fork_filter(saved.contains(*item), false)).count();
        let union = single.clone().union(saved.clone()).len();
        assert!(oracle::fork_counts(single.len(), saved.len(), live_only, saved_only, common, union));
        assert!(oracle::group_reunion(single == saved, live_only, saved_only, common));
        let distinct = single.iter().chain(saved.iter())
            .filter(|k| oracle::exclusive_member(single.contains(*k), saved.contains(*k))).count();
        assert!(oracle::fork_symmetric_difference(single.len(), saved.len(), common, distinct));
        let removed = Members::leave(&mut single, &&one);
        assert!(oracle::group_redetached(removed, single.len(), saved.len(), saved.contains(&one)));
        let removed = Members::leave(&mut saved, &&one);
        assert!(oracle::group_last_fork(
            removed, EmptyGroup::<&String>::is_none(&saved), EmptyGroup::<&String>::is_none(&single),
            saved.len(), single.len(),
        ));
        assert!(oracle::complete_cycle(oracle::fresh_group_cycle::<&String, BTreeSet<String>>(&one)));
        assert!(oracle::complete_cycle(oracle::fresh_group_cycle::<&String, BTreeSet<&String>>(&one)));
        assert!(oracle::complete_cycle(oracle::fresh_group_cycle::<(u32, &String), BTreeSet<(u32, String)>>((7, &one))));
    }

    #[test]
    fn set_adapters_agree_on_displacement_and_repeated_removal() {
        assert!(!oracle::entered_residue(1, 2, 0, 0, Some(1), Some(1), 1));
        assert!(!oracle::entry_predecessor(1, Some(1), Some(1), 1));
        assert!(!oracle::entry_suffix(1, 1, Some(1), Some(1)));
        assert!(!oracle::entered_reverse_rank(1, 0, Some(1), Some(1), 0, 1));
        assert_eq!(oracle::displacement_observation(1, true, Some(0)), (false, false));
        assert!(!oracle::removal_successor(1, Some(1), Some(1)));
        assert!(!oracle::member_displacement(1, Some(2), 1, 1));
        let mut tree = BTreeSet::<u32>::new();
        let mut native = imbl::OrdSet::<u32>::new();
        let (mut shared, empty) = oracle::new_group::<u32, imbl::OrdSet<u32>>();
        assert!(oracle::vacant_group(empty, shared.len(), shared.iter().next().copied(), shared.iter().next_back().copied()));
        assert!(!oracle::removal_predecessor(1, 1, Some(1), Some(1)));
        assert!(!oracle::endpoint_entry_result(2, None, 2));
        assert!(!oracle::set_adapter_state(1, 1, 1, true, false, true));
        assert!(!oracle::set_edit_position(3, true, Some(3), None));
        assert!(!oracle::set_snapshot_rank(2, 1, true, 0, 1));
        assert!(!oracle::union_snapshot(1, 1, 1, false));
        assert!(!oracle::fork_counts(1, 2, 1, 0, 1, 2));
        assert!(!oracle::singleton_merge(1, 1, 2, false, (true, true), (Some(1), Some(0))));
        assert!(!oracle::pop_order(Some(0), Some(11), Some(11), 0));
        assert!(!oracle::endpoint_removal_result(3, None, 0));
        assert!(!oracle::endpoint_survivors(1, false, true, false));
        for (step, item) in oracle::endpoint_entries().into_iter().enumerate() {
            let prior_size = native.len();
            let displaced = native.insert(item);
            assert!(oracle::endpoint_entry_result(step, displaced, native.len()));
            assert!(oracle::member_displacement(item, displaced, prior_size, native.len()));
            let (fresh, valid) = oracle::displacement_observation(item, tree.contains(&item), displaced);
            assert!(valid);
            assert!(oracle::compare_enter(&mut tree, item, fresh));
            assert!(oracle::compare_displaced(&mut shared, item, displaced));
            assert!(oracle::entry_predecessor(
                item, tree.range(..item).next_back().copied(),
                shared.iter().rev().copied().find(|&k| oracle::rank_prefix(k, item, false)), tree.range(..item).count(),
            ));
            let mut suffix = tree.range((std::ops::Bound::Excluded(item), std::ops::Bound::Unbounded));
            let above = suffix.clone().count();
            let mut cursor = shared.iter();
            assert!(oracle::entry_suffix(
                item, above, suffix.next().copied(),
                shared.iter().copied().find(|&k| oracle::rank_prefix(item, k, false)),
            ));
            assert!(oracle::entered_reverse_rank(
                item, above, native.iter().nth_back(above).copied(), cursor.nth_back(above).copied(),
                cursor.count(), tree.range(..item).count(),
            ));
            let below = tree.range(..item).count();
            let mut forward = shared.iter();
            assert!(oracle::entered_residue(
                item, tree.len(), below, above, native.iter().nth(below).copied(),
                forward.nth(below).copied(), forward.count(),
            ));
            assert!(oracle::endpoint_rank(item, shared.contains(&0), shared.contains(&1), tree.range(..item).count()));
            assert!(oracle::endpoint_members(
                shared.len(), shared.contains(&0), shared.contains(&1), shared.contains(&u32::MAX),
            ));
            assert!(oracle::entered_items(
                step, shared.contains(&0), shared.contains(&1), shared.contains(&u32::MAX),
            ));
            assert!(oracle::same_members(&tree, item, 0, shared.contains(&item), shared.contains(&0)));
            assert!(oracle::compare_empty(&shared, tree.len()));
            assert!(oracle::same_extremes(
                tree.first().copied(), tree.last().copied(),
                shared.iter().next().copied(), shared.iter().next_back().copied(),
            ));
            assert!(oracle::set_adapter_state(
                tree.len(), native.len(), shared.len(), native == shared, tree.contains(&item), true,
            ));
        }
        for (step, item) in oracle::endpoint_removals().into_iter().enumerate() {
            let saved = shared.clone();
            let size = native.len();
            let removed = native.remove(&item);
            assert!(oracle::endpoint_removal_result(step, removed, native.len()));
            assert!(oracle::removal_size(size, native.len(), removed, item));
            let (absent, valid) = oracle::displacement_observation(item, tree.contains(&item), removed);
            assert!(valid);
            assert!(oracle::compare_leave(&mut tree, item, !absent));
            assert!(oracle::compare_removed(&mut shared, item, removed));
            assert!(oracle::adapter_ranks(
                (tree.range(..item).count(), shared.iter().take_while(|&&k| oracle::rank_prefix(k, item, false)).count()),
                (tree.range(..=item).count(), shared.iter().take_while(|&&k| oracle::rank_prefix(k, item, true)).count()),
                false,
            ));
            let rank = tree.range(..item).count();
            assert!(oracle::removal_successor(
                item, saved.iter().find(|&&k| oracle::rank_prefix(item, k, false)).copied(),
                shared.iter().nth(rank).copied(),
            ));
            assert!(oracle::removal_predecessor(
                item, rank, saved.iter().take(rank).last().copied(), tree.range(..item).next_back().copied(),
            ));
            assert!(oracle::removed_item_boundary(item, rank, shared.len(), shared.iter().nth(rank).copied()));
            assert!(oracle::set_snapshot_rank(
                saved.len(), shared.len(), !absent,
                saved.iter().take_while(|&&k| oracle::rank_prefix(k, item, false)).count(), tree.range(..item).count(),
            ));
            assert!(oracle::endpoint_rank(item, shared.contains(&0), shared.contains(&1), tree.range(..item).count()));
            assert!(oracle::endpoint_members(
                shared.len(), shared.contains(&0), shared.contains(&1), shared.contains(&u32::MAX),
            ));
            assert!(oracle::endpoint_survivors(
                step, shared.contains(&0), shared.contains(&1), shared.contains(&u32::MAX),
            ));
            assert!(oracle::same_members(&tree, item, 1, shared.contains(&item), shared.contains(&1)));
            assert!(oracle::isolated_member(
                removed.is_some(), saved.contains(&item), shared.contains(&item), native.contains(&item), size, saved.len(),
            ));
            assert!(oracle::compare_empty(&shared, tree.len()));
            assert!(oracle::same_extremes(
                tree.first().copied(), tree.last().copied(),
                shared.iter().next().copied(), shared.iter().next_back().copied(),
            ));
            assert!(oracle::set_adapter_state(
                tree.len(), native.len(), shared.len(), native == shared, tree.contains(&item), false,
            ));
        }
    }

    #[test]
    fn a_shared_set_is_a_set() {
        assert!(!oracle::singleton_intersection(false, Some(0), None, Some(0)));
        assert!(!oracle::union_after_back(true, Some(0), Some(0), None));
        assert!(!oracle::singleton_union_members(false, true, false, false));
        let mut set = imbl::OrdSet::<u32>::new();
        let first = set.insert(0);
        let again = set.insert(0);
        let saved = set.clone();
        let removed = set.remove(&0);
        assert!(oracle::shared_set_fork(removed, saved.contains(&0), set.contains(&0), saved.len()));
        assert!(oracle::shared_displacement(first, again, removed, set.len()));
        let displaced = set.insert(0);
        assert!(oracle::shared_reentry(displaced, set.contains(&0), saved.contains(&0), set.len()));
        let removed = set.remove(&0);
        let displaced = set.insert(1);
        assert!(oracle::shared_set_independent(removed, displaced, set.contains(&1), saved.contains(&1)));
        let union = set.clone().union(saved.clone());
        let mut cursor = union.iter().copied();
        assert!(oracle::union_after_back(set == saved, cursor.next_back(), cursor.next(), cursor.next_back()));
        {
            let mut common = set.iter().copied().filter(|k| saved.contains(k));
            assert!(oracle::singleton_intersection(
                set == saved, common.next(), common.next(), saved.iter().next().copied(),
            ));
        }
        let last = oracle::union_last_index(set == saved);
        assert!(oracle::singleton_union_order(
            set == saved, union.iter().nth_back(last).copied(), union.iter().nth(last).copied(),
        ));
        assert!(oracle::union_interior(set == saved, union.iter().nth(1).copied(), union.iter().nth_back(1).copied()));
        assert!(oracle::singleton_union_members(
            set == saved, set.contains(&1), saved.contains(&1), union.contains(&1),
        ));
        assert!(oracle::union_rank(
            set == saved, union.iter().take_while(|&&k| oracle::rank_prefix(k, 1, false)).count(),
            union.iter().skip_while(|&&k| oracle::rank_prefix(k, 1, false)).count(), union.len(),
        ));
        assert!(oracle::singleton_merge(
            set.len(), saved.len(), union.len(), set == saved, (union.contains(&0), union.contains(&1)),
            (union.iter().next().copied(), union.iter().next_back().copied()),
        ));
        assert!(oracle::disjoint_singletons(
            set.len(), saved.len(), set.contains(&0), saved.contains(&0), set.contains(&1), saved.contains(&1),
        ));
        let inserted = set.insert(0);
        let removed = set.remove(&1);
        assert!(oracle::shared_set_exchange(inserted, removed, set == saved, set.len()));
        let union = set.clone().union(saved.clone());
        let mut cursor = union.iter().copied();
        assert!(oracle::union_after_back(set == saved, cursor.next_back(), cursor.next(), cursor.next_back()));
        {
            let mut common = set.iter().copied().filter(|k| saved.contains(k));
            assert!(oracle::singleton_intersection(
                set == saved, common.next(), common.next(), saved.iter().next().copied(),
            ));
        }
        let last = oracle::union_last_index(set == saved);
        assert!(oracle::singleton_union_order(
            set == saved, union.iter().nth_back(last).copied(), union.iter().nth(last).copied(),
        ));
        assert!(oracle::union_interior(set == saved, union.iter().nth(1).copied(), union.iter().nth_back(1).copied()));
        assert!(oracle::singleton_union_members(
            set == saved, set.contains(&0), saved.contains(&0), union.contains(&0),
        ));
        assert!(oracle::union_rank(
            set == saved, union.iter().take_while(|&&k| oracle::rank_prefix(k, 1, false)).count(),
            union.iter().skip_while(|&&k| oracle::rank_prefix(k, 1, false)).count(), union.len(),
        ));
        assert!(oracle::singleton_merge(
            set.len(), saved.len(), union.len(), set == saved, (union.contains(&0), union.contains(&1)),
            (union.iter().next().copied(), union.iter().next_back().copied()),
        ));
        let size = set.len();
        let removed = set.remove(&0);
        assert!(oracle::removal_size(size, set.len(), removed, 0));
        assert!(!oracle::set_double_skip(&[0, 11], 1, Some(11), Some(0)));
        assert!(!oracle::set_meeting(3, 2, None, None));
        assert!(!oracle::cross_hints(4, 1, (0, None), (1, None)));
        a_set_is_a_list::<imbl::OrdSet<u32>>(|set, item| set.contains(&item), |set| set.len());
    }

    #[test]
    fn a_standard_set_is_a_set() {
        assert!(!oracle::pop_reassembly((Some(0), Some(11), Some(1)), Some(0), Some(11), Some(1)));
        assert!(!oracle::split_boundary(11, Some(11), Some(11), false));
        assert!(!oracle::split_reverse_drain(Some(u32::MAX), Some(0), None, Some(0)));
        assert!(!oracle::pop_frame(Some(0), Some(2), Some(2), Some(2)));
        let mut set = BTreeSet::from(oracle::extreme_items());
        let mut left = set.clone();
        let mut right = left.split_off(&11);
        assert!(oracle::split_boundary(11, left.last().copied(), right.first().copied(), left.contains(&11)));
        let mut cursor = right.iter().copied();
        assert!(oracle::split_reverse_drain(cursor.next_back(), cursor.next(), cursor.next_back(), left.first().copied()));
        assert!(oracle::extreme_split(left.last().copied(), right.first().copied(), left.len(), right.len()));
        left.append(&mut right);
        assert!(oracle::extreme_rejoin(left == set, right.len(), left.first().copied(), left.last().copied()));
        let top = left.split_off(&u32::MAX);
        assert!(oracle::split_boundary(u32::MAX, left.last().copied(), top.first().copied(), left.contains(&u32::MAX)));
        assert!(oracle::split_middle(
            set.iter().nth(1).copied(), left.iter().nth(1).copied(), top.iter().next_back().copied(),
        ));
        assert!(oracle::maximum_split(left.last().copied(), top.first().copied(), left.len(), top.len()));
        let mut upper = top;
        left.append(&mut upper);
        assert!(oracle::rejoined_extremes(left.first().copied(), left.last().copied(), left.len(), upper.len()));
        let before = set.len();
        let middle = set.iter().nth(1).copied();
        let low = set.pop_first();
        assert!(oracle::pop_step(before, set.len(), low, set.first().copied(), true));
        let remaining = set.len();
        assert!(oracle::popped_minimum(low, set.first().copied(), set.last().copied(), set.len()));
        let high = set.pop_last();
        assert!(oracle::pop_survivor(middle, set.first().copied(), set.last().copied(), set.len()));
        assert!(oracle::pop_interval(low, high, set.first().copied(), set.range(1..u32::MAX).count()));
        assert!(oracle::pop_frame(low, high, set.first().copied(), set.last().copied()));
        assert!(oracle::pop_step(remaining, set.len(), high, set.last().copied(), false));
        assert!(oracle::pop_ranks(before, set.len(), low, set.first().copied(), high));
        assert!(oracle::standard_extremes(low, high, set.first().copied(), set.len()));
        let last = set.pop_last();
        assert!(oracle::pop_order(low, high, last, set.len()));
        assert!(oracle::pop_reassembly(
            (left.first().copied(), left.iter().nth(1).copied(), left.last().copied()), low, high, last,
        ));
        assert!(oracle::last_extreme(last, set.pop_first(), set.pop_last(), set.len()));
        assert!(!oracle::set_double_skip(&[0, 5, 11], 1, Some(11), Some(5)));
        assert!(!oracle::set_meeting(2, 0, Some(0), Some(0)));
        assert!(!oracle::set_prefix(&[0, 11], 1, Some(11), Some(0)));
        a_set_is_a_list::<BTreeSet<u32>>(|set, item| Asked::holds(set, &item), |set| set.len());
    }
}
