//! The one form in which a proof speaks of a map and of a set by key.
//!
//! [`Tables`], [`Rows`], [`Ascending`] and [`Members`] say what is asked of the map or set behind them: it gives back what was put
//! into it, a change of one entry leaves the others, and a search between two bounds finds the lowest entry that passes a test.
//! [`change_one`] and [`alter`] change one entry. The Verus area `one_table` proves these two, and other areas prove functions of
//! their own over the same traits.
//!
//! No proof reads a map itself. That `imbl::OrdMap` and `std::collections::BTreeMap` do what the traits say is a premise, and
//! the tests of this file compare each operation with a plain list. In a proof two keys are one key or they are two. A map takes
//! them for one when their order ties, so a key type needs an order under which a name ties with itself alone (`lawful_keys`,
//! `byte_order_keys`).

#![allow(unexpected_cfgs)]

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use std::{collections::{BTreeMap, BTreeSet}, ops::Bound};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
pub trait Shown<K, V> {}
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl<K, V, M> Shown<K, V> for M {}
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
pub trait Contained<T> {}
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl<T, S> Contained<T> for S {}
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
pub trait Ordered {}
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl<K> Ordered for K {}
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
pub trait Meant<K, V> {}
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl<K, V, C> Meant<K, V> for C {}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
    pub trait Shown<K, V> {
        spec fn held(&self, key: K) -> Option<V>;
    }

    pub trait Contained<T> {
        spec fn has(&self, item: T) -> bool;
    }

    pub trait Ordered {
        spec fn below(&self, other: &Self) -> bool;
    }

    /// What a walk over all entries makes of one of them. None drops it.
    pub trait Meant<K, V> {
        spec fn made(&self, key: K, value: V) -> Option<V>;
    }

    pub open spec fn owned<V>(held: Option<&V>) -> Option<V> {
        match held { Some(value) => Some(*value), None => None }
    }

    /// `change` makes `made` from the entry `held`.
    pub open spec fn makes<V, E, Change: FnOnce(Option<&V>) -> Result<V, E>>(change: Change, held: Option<V>, made: V) -> bool {
        exists|given: Option<&V>| owned(given) == held && #[trigger] call_ensures(change, (given,), Ok::<V, E>(made))
    }

    /// `after` holds `made` for `key`, and for every other key what `before` held.
    pub open spec fn only<K, V, M: Shown<K, V>>(before: M, after: M, key: K, made: V) -> bool {
        forall|other: K| #[trigger] after.held(other) == if other == key { Some(made) } else { before.held(other) }
    }

    /// `key` lies above `after` and at or below `through`. A bound that is None leaves that side open.
    pub open spec fn between<K: Ordered>(after: Option<&K>, through: Option<&K>, key: K) -> bool {
        &&& after matches Some(after) ==> after.below(&key)
        &&& through matches Some(through) ==> key.below(through) || key == *through
    }
}

/// The entries by key.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
pub trait Tables<K, V>: Shown<K, V> {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures owned(out) == self.held(*key)))]
    fn get(&self, key: &K) -> Option<&V>;

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        ensures forall|other: K| #[trigger] final(self).held(other)
            == if other == key { Some(made) } else { old(self).held(other) },
    ))]
    fn set(&mut self, key: K, made: V);
}

/// Entries that can go.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
pub trait Rows<K, V>: Tables<K, V> {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        out == old(self).held(*key),
        forall|other: K| #[trigger] final(self).held(other) == if other == *key { None } else { old(self).held(other) },
    ))]
    fn take(&mut self, key: &K) -> Option<V>;

    /// Puts what `change` makes of each entry in its place, or drops it.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(ensures
        forall|key: K| #[trigger] final(self).held(key) == match old(self).held(key) {
            Some(value) => change.made(key, value),
            None => None,
        },
    ))]
    fn restate<C: Restates<K, V>>(&mut self, change: &C);
}

/// A change that a walk makes of every entry.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
pub trait Restates<K, V>: Meant<K, V> {
    /// Changes `value`, and answers whether the entry stays.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        out ==> self.made(*key, *old(value)) == Some(*final(value)),
        !out ==> self.made(*key, *old(value)) is None,
    ))]
    fn change(&self, key: &K, value: &mut V) -> bool;
}

/// Entries that are searched in the order of their keys.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
pub trait Ascending<K: Ordered, V>: Tables<K, V> {
    /// The lowest entry above `after` and at or below `through` that passes `test`. A bound that is None leaves that side open.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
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

/// A set.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
pub trait Members<T>: Contained<T> {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == self.has(*item)))]
    fn holds(&self, item: &T) -> bool;

    /// Puts `item` in, and answers whether it was not there.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        out == !old(self).has(item),
        forall|other: T| #[trigger] final(self).has(other) == (old(self).has(other) || other == item),
    ))]
    fn enter(&mut self, item: T) -> bool;

    /// Takes `item` out, and answers whether it was there.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        out == old(self).has(*item),
        forall|other: T| #[trigger] final(self).has(other) == (old(self).has(other) && other != *item),
    ))]
    fn leave(&mut self, item: &T) -> bool;
}

/// A set that can be made empty, and says whether it is.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
pub trait Grouped<T>: Members<T> + Sized {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures forall|item: T| !#[trigger] out.has(item)))]
    fn none() -> Self;

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        out ==> forall|item: T| !#[trigger] self.has(item),
        !out ==> exists|item: T| self.has(item),
    ))]
    fn is_none(&self) -> bool;
}

/// Believed of `imbl` and of the standard library, whose code no proof here reads. For the maps of `imbl` it holds of this map
/// alone and not of the maps that share its nodes.
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
mod believed {
    use super::{Ascending, BTreeMap, BTreeSet, Bound, Grouped, Members, Restates, Rows, Tables};

    /// The two bounds, or None where no key can lie between them: a standard map stops the program there.
    fn bounds<'k, K: Ord>(after: Option<&'k K>, through: Option<&'k K>) -> Option<(Bound<&'k K>, Bound<&'k K>)> {
        if let (Some(after), Some(through)) = (after, through) {
            if after >= through { return None; }
        }
        Some((after.map_or(Bound::Unbounded, Bound::Excluded), through.map_or(Bound::Unbounded, Bound::Included)))
    }

    impl<K: Ord, V> Tables<K, V> for BTreeMap<K, V> {
        fn get(&self, key: &K) -> Option<&V> { BTreeMap::get(self, key) }
        fn set(&mut self, key: K, made: V) { self.insert(key, made); }
    }

    impl<K: Ord, V> Rows<K, V> for BTreeMap<K, V> {
        fn take(&mut self, key: &K) -> Option<V> { self.remove(key) }
        fn restate<C: Restates<K, V>>(&mut self, change: &C) { self.retain(|key, value| change.change(key, value)); }
    }

    impl<K: Ord, V> Ascending<K, V> for BTreeMap<K, V> {
        fn first_where<'a, T: Fn(&K, &V) -> bool>(&'a self, after: Option<&K>, through: Option<&K>, test: T) -> Option<(&'a K, &'a V)> {
            self.range::<K, _>(bounds(after, through)?).find(|(key, value)| test(key, value))
        }
    }

    impl<K: Ord + Clone, V: Clone> Tables<K, V> for imbl::OrdMap<K, V> {
        fn get(&self, key: &K) -> Option<&V> { imbl::OrdMap::get(self, key) }
        fn set(&mut self, key: K, made: V) { self.insert(key, made); }
    }

    impl<'k, K: Ord + Clone, V: Clone> Tables<&'k K, V> for imbl::OrdMap<K, V> {
        fn get(&self, key: &&'k K) -> Option<&V> { imbl::OrdMap::get(self, *key) }
        fn set(&mut self, key: &'k K, made: V) { self.insert(key.clone(), made); }
    }

    impl<K: Ord + Clone, V: Clone> Rows<K, V> for imbl::OrdMap<K, V> {
        fn take(&mut self, key: &K) -> Option<V> { self.remove(key) }
        fn restate<C: Restates<K, V>>(&mut self, change: &C) {
            *self = std::mem::take(self).into_iter()
                .filter_map(|(key, mut value)| change.change(&key, &mut value).then_some((key, value))).collect();
        }
    }

    impl<K: Ord + Clone, V: Clone> Ascending<K, V> for imbl::OrdMap<K, V> {
        fn first_where<'a, T: Fn(&K, &V) -> bool>(&'a self, after: Option<&K>, through: Option<&K>, test: T) -> Option<(&'a K, &'a V)> {
            self.range::<_, K>(bounds(after, through)?).find(|(key, value)| test(key, value))
        }
    }

    impl<T: Ord> Members<T> for BTreeSet<T> {
        fn holds(&self, item: &T) -> bool { self.contains(item) }
        fn enter(&mut self, item: T) -> bool { self.insert(item) }
        fn leave(&mut self, item: &T) -> bool { self.remove(item) }
    }

    impl<T: Ord + Clone> Members<T> for imbl::OrdSet<T> {
        fn holds(&self, item: &T) -> bool { self.contains(item) }
        fn enter(&mut self, item: T) -> bool { self.insert(item).is_none() }
        fn leave(&mut self, item: &T) -> bool { self.remove(item).is_some() }
    }

    impl<'t, T: Ord + Clone> Members<&'t T> for BTreeSet<T> {
        fn holds(&self, item: &&'t T) -> bool { self.contains(*item) }
        fn enter(&mut self, item: &'t T) -> bool { self.insert(item.clone()) }
        fn leave(&mut self, item: &&'t T) -> bool { self.remove(*item) }
    }

    impl<'t, T: Ord + Clone> Members<&'t T> for imbl::OrdSet<T> {
        fn holds(&self, item: &&'t T) -> bool { self.contains(*item) }
        fn enter(&mut self, item: &'t T) -> bool { self.insert(item.clone()).is_none() }
        fn leave(&mut self, item: &&'t T) -> bool { self.remove(*item).is_some() }
    }

    impl<'t, A: Ord + Copy, T: Ord + Clone> Members<(A, &'t T)> for BTreeSet<(A, T)> {
        fn holds(&self, item: &(A, &'t T)) -> bool { self.contains(&(item.0, item.1.clone())) }
        fn enter(&mut self, item: (A, &'t T)) -> bool { self.insert((item.0, item.1.clone())) }
        fn leave(&mut self, item: &(A, &'t T)) -> bool { self.remove(&(item.0, item.1.clone())) }
    }

    impl<'t, A: Ord + Copy, T: Ord + Clone> Members<(A, &'t T)> for imbl::OrdSet<(A, T)> {
        fn holds(&self, item: &(A, &'t T)) -> bool { self.contains(&(item.0, item.1.clone())) }
        fn enter(&mut self, item: (A, &'t T)) -> bool { self.insert((item.0, item.1.clone())).is_none() }
        fn leave(&mut self, item: &(A, &'t T)) -> bool { self.remove(&(item.0, item.1.clone())).is_some() }
    }

    impl<T: Ord> Grouped<T> for BTreeSet<T> {
        fn none() -> Self { BTreeSet::new() }
        fn is_none(&self) -> bool { self.is_empty() }
    }

    impl<'t, T: Ord + Clone> Grouped<&'t T> for BTreeSet<T> {
        fn none() -> Self { BTreeSet::new() }
        fn is_none(&self) -> bool { self.is_empty() }
    }

    impl<'t, T: Ord + Clone> Grouped<&'t T> for imbl::OrdSet<T> {
        fn none() -> Self { imbl::OrdSet::new() }
        fn is_none(&self) -> bool { self.is_empty() }
    }
}

/// Puts what `change` makes of the entry of `table` in its place. No other entry changes, and a refusal changes none.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires forall|held: Option<&V>| #[trigger] call_requires(change, (held,)),
    ensures
        out is Ok ==> exists|made: V| #[trigger] makes(change, old(tables).held(table), made)
            && only(*old(tables), *final(tables), table, made),
        out is Err ==> *final(tables) == *old(tables),
))]
pub fn change_one<K: Copy, V, E, M: Tables<K, V>, Change: FnOnce(Option<&V>) -> Result<V, E>>(
    tables: &mut M, table: K, change: Change,
) -> Result<(), E> {
    let held = tables.get(&table);
    let made = match change(held) {
        Ok(made) => made,
        Err(refused) => return Err(refused),
    };
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(makes(change, tables.held(table), made)); }
    tables.set(table, made);
    Ok(())
}

/// Puts what `change` makes of the entry of `key` in its place, or leaves the key without one. No other entry changes.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
    requires call_requires(change, (old(map).held(key),)),
    ensures
        call_ensures(change, (old(map).held(key),), final(map).held(key)),
        forall|other: K| other != key ==> #[trigger] final(map).held(other) == old(map).held(other),
))]
pub fn alter<K, V, M: Rows<K, V>, Change: FnOnce(Option<V>) -> Option<V>>(map: &mut M, key: K, change: Change) {
    let held = map.take(&key);
    if let Some(made) = change(held) { map.set(key, made); }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    /// Drops the entries of keys that three divides, and doubles the others.
    struct Doubles;

    impl Restates<u32, u32> for Doubles {
        fn change(&self, key: &u32, value: &mut u32) -> bool {
            *value *= 2;
            key % 3 != 0
        }
    }

    /// The model: a list of entries, searched from end to end.
    #[derive(Clone, Default)]
    struct Plain(Vec<(u32, u32)>);

    impl Plain {
        fn get(&self, key: u32) -> Option<u32> { self.0.iter().find(|entry| entry.0 == key).map(|entry| entry.1) }

        fn put(&mut self, key: u32, value: Option<u32>) {
            self.0.retain(|entry| entry.0 != key);
            self.0.extend(value.map(|value| (key, value)));
        }

        fn first(&self, after: Option<u32>, through: Option<u32>, test: impl Fn(u32) -> bool) -> Option<(u32, u32)> {
            self.0.iter().copied().filter(|&(key, value)| {
                after.is_none_or(|after| after < key) && through.is_none_or(|through| key <= through) && test(value)
            }).min()
        }
    }

    fn agrees<M: Ascending<u32, u32>>(map: &M, plain: &Plain) {
        for key in 0..24 { assert_eq!(Tables::get(map, &key).copied(), plain.get(key), "{key}"); }
        let edges: Vec<_> = std::iter::once(None).chain([0, 1, 7, 12, 23, 40].map(Some)).collect();
        for &after in &edges {
            for &through in &edges {
                for odd in [false, true] {
                    let test = |value: u32| !odd || value % 2 == 1;
                    let found = map.first_where(after.as_ref(), through.as_ref(), |_, value| test(*value)).map(|(key, value)| (*key, *value));
                    assert_eq!(found, plain.first(after, through, test), "{after:?} {through:?} {odd}");
                }
            }
        }
    }

    fn a_map_is_a_list<M: Ascending<u32, u32> + Rows<u32, u32> + Default + Clone>() {
        let (mut map, mut plain) = (M::default(), Plain::default());
        let mut before = Vec::new();
        agrees(&map, &plain);
        for step in 0..96_u32 {
            if step % 16 == 0 { before.push((map.clone(), plain.clone())); }
            let key = step * 7 % 24;
            match step % 6 {
                0..=2 => { map.set(key, step); plain.put(key, Some(step)); }
                3 => { assert_eq!(map.take(&key), plain.get(key)); plain.put(key, None); }
                // The entry of the key, or a new one.
                4 => {
                    alter(&mut map, key, |held| Some(held.unwrap_or_default() + 1));
                    plain.put(key, Some(plain.get(key).unwrap_or_default() + 1));
                }
                _ => { alter(&mut map, key, |held| held.filter(|value| value % 2 == 0)); plain.put(key, plain.get(key).filter(|value| value % 2 == 0)); }
            }
            agrees(&map, &plain);
            if step % 32 == 31 {
                map.restate(&Doubles);
                plain.0 = plain.0.iter().filter(|entry| entry.0 % 3 != 0).map(|&(key, value)| (key, value * 2)).collect();
                agrees(&map, &plain);
            }
        }
        for (map, plain) in &before { agrees(map, plain); }
    }

    #[test]
    fn a_shared_map_is_a_map() { a_map_is_a_list::<imbl::OrdMap<u32, u32>>(); }

    #[test]
    fn a_standard_map_is_a_map() { a_map_is_a_list::<BTreeMap<u32, u32>>(); }

    #[test]
    fn a_borrowed_key_is_the_key() {
        let mut map = imbl::OrdMap::<String, u32>::new();
        let (one, other) = (String::from("one"), String::from("other"));
        change_one(&mut map, &one, |held| if held.is_none() { Ok(1) } else { Err(()) }).unwrap();
        assert_eq!(change_one(&mut map, &one, |held| held.map_or(Ok(1), |_| Err("taken"))), Err("taken"));
        assert_eq!((Tables::get(&map, &&one), Tables::get(&map, &&other)), (Some(&1), None));
    }

    fn a_set_is_a_list<S: Members<u32> + Default>() {
        let (mut set, mut plain) = (S::default(), Vec::<u32>::new());
        for step in 0..60_u32 {
            let item = step * 5 % 11;
            let there = plain.contains(&item);
            if step % 3 == 0 {
                assert_eq!(set.leave(&item), there);
                plain.retain(|other| *other != item);
            } else {
                assert_eq!(set.enter(item), !there);
                if !there { plain.push(item); }
            }
            for item in 0..11 { assert_eq!(set.holds(&item), plain.contains(&item), "{item}"); }
        }
    }

    /// The sets that take a borrowed item, alone or behind a number, hold what the plain list holds.
    fn a_borrowed_item_is_the_item<S, Pairs>()
    where
        S: for<'t> Members<&'t String> + Default,
        Pairs: for<'t> Members<(u8, &'t String)> + Default,
    {
        let (mut set, mut pairs) = (S::default(), Pairs::default());
        let (one, other) = (String::from("one"), String::from("other"));
        assert!(set.enter(&one) && !set.enter(&one) && set.holds(&&one) && !set.holds(&&other));
        assert!(!set.leave(&&other) && set.leave(&&one) && !set.leave(&&one) && !set.holds(&&one));
        assert!(pairs.enter((1, &one)) && !pairs.enter((1, &one)) && pairs.enter((2, &one)));
        assert!(!pairs.leave(&(1, &other)) && pairs.leave(&(1, &one)) && !pairs.holds(&(1, &one)) && pairs.holds(&(2, &one)));
    }

    #[test]
    fn a_borrowed_item_is_the_item_in_both_sets() {
        a_borrowed_item_is_the_item::<imbl::OrdSet<String>, imbl::OrdSet<(u8, String)>>();
        a_borrowed_item_is_the_item::<BTreeSet<String>, BTreeSet<(u8, String)>>();
        let mut group = <imbl::OrdSet<String> as Grouped<&String>>::none();
        assert!(Grouped::<&String>::is_none(&group));
        group.insert(String::from("one"));
        assert!(!Grouped::<&String>::is_none(&group));
        let (one, mut plain) = (String::from("one"), <BTreeSet<String> as Grouped<&String>>::none());
        assert!(Grouped::<&String>::is_none(&plain) && plain.enter(&one) && !Grouped::<&String>::is_none(&plain));
        let mut borrowed = <BTreeSet<&String> as Grouped<&String>>::none();
        assert!(Grouped::<&String>::is_none(&borrowed) && Members::<&String>::enter(&mut borrowed, &one) && !Grouped::<&String>::is_none(&borrowed));
    }

    #[test]
    fn a_shared_set_is_a_set() { a_set_is_a_list::<imbl::OrdSet<u32>>(); }

    #[test]
    fn a_standard_set_is_a_set() { a_set_is_a_list::<BTreeSet<u32>>(); }
}
