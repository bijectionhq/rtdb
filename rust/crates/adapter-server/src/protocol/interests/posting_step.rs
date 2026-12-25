//! Where the interest index lists an interest, and what it finds for a touched row.
//!
//! An interest is listed under its destinations (every place, its places, its place families) and there under the shape of
//! its filter. One law holds through every addition and withdrawal of another interest: a listed interest stays listed, and
//! a row that lies at one of its destinations and meets its shape finds it. So nothing that a reader waits for is lost here.
//! What is found may be too much: the caller tests the filter itself.
//!
//! The premises ([`premises`]): the keys have a lawful order whose ties are equalities, and the bounds of a range have a
//! lawful order. Two values that tie are read as one here, although two NaNs may differ in bits that no comparison reads. Verus area `interest_postings`.

#![allow(unexpected_cfgs)]
#![allow(clippy::ptr_arg, reason = "A vector shows its items to Verus without a conversion.")]

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

#[cfg(verus_keep_ghost)]
use vstd::{laws_cmp::{obeys_cmp, obeys_cmp_concrete_eq}, prelude::*, std_specs::btree::*};

use super::interval_tree::{self, End, Entry, Order, Tree, copied};
#[cfg(verus_keep_ghost)]
use super::interval_tree::{has, holds, lawful, sound};

pub(super) type Ids = BTreeSet<u64>;
pub(super) type Shelf<K> = BTreeMap<K, Ids>;

/// What a filter asks of a row, as far as the index can tell rows apart by it.
pub(crate) enum Shape<I, C, W, O, T> {
    /// The row has one of these ids.
    Ids(Vec<I>),
    /// The row holds these values in these columns.
    Values { columns: C, values: W },
    /// The position of the row under the order lies past `after` and not past `through`.
    Range { order: O, after: End<T>, through: End<T> },
    /// Any row may pass.
    Residual,
}

/// The interests of one destination.
pub(super) struct Postings<I, C, W, O, T> {
    pub(super) all: Ids,
    pub(super) by_id: Shelf<I>,
    pub(super) by_values: Vec<(C, Shelf<W>)>,
    pub(super) ranges: Vec<(O, Tree<T>)>,
    pub(super) residual: Ids,
}

/// Where an interest is listed.
pub(super) struct Destinations<K> {
    pub(super) every: bool,
    pub(super) places: Vec<K>,
    pub(super) families: Vec<K>,
}

/// The interests of one table.
pub(super) struct Table<K, I, C, W, O, T> {
    pub(super) every: Postings<I, C, W, O, T>,
    pub(super) places: BTreeMap<K, Postings<I, C, W, O, T>>,
    pub(super) families: BTreeMap<K, Postings<I, C, W, O, T>>,
}

/// What a search found: ids, and whole sets of them.
pub(super) struct Found<'a> {
    pub(super) ids: Vec<u64>,
    pub(super) sets: Vec<&'a Ids>,
}

#[cfg(not(verus_keep_ghost))]
pub(super) trait Row<C, W, O, T> {}
#[cfg(not(verus_keep_ghost))]
impl<C, W, O, T, R> Row<C, W, O, T> for R {}

#[cfg(verus_keep_ghost)]
verus! {

broadcast use {
    lemma_btree_map_get_ensures_if_obeys_cmp_concrete_eq, lemma_btree_map_get_mut_ensures_if_obeys_cmp_concrete_eq,
    lemma_btree_map_insert_ensures_if_obeys_cmp_concrete_eq, lemma_btree_map_remove_ensures_if_obeys_cmp_concrete_eq,
    lemma_btree_set_insert_ensures_if_obeys_cmp_concrete_eq, lemma_btree_set_remove_ensures_if_obeys_cmp_concrete_eq,
};

/// What a row holds.
pub trait Row<C, W, O, T> {
    spec fn values_of(&self, columns: C) -> W;
    spec fn position_of(&self, order: O) -> T;
}

/// Keys that tie are one key.
pub(crate) open spec fn plain<K: Ord>() -> bool { obeys_cmp::<K>() && obeys_cmp_concrete_eq::<K>() }

pub(crate) open spec fn premises<I: Ord, W: Ord, O: Order<T>, T>() -> bool {
    plain::<I>() && plain::<W>() && forall|order: O| #[trigger] lawful::<T, O>(order)
}

pub(crate) proof fn numbers_are_plain()
    ensures plain::<u64>(),
{
    reveal(obeys_cmp);
    reveal(vstd::laws_cmp::obeys_cmp_partial_ord);
    reveal(vstd::laws_cmp::obeys_cmp_ord);
    reveal(obeys_cmp_concrete_eq);
}

pub(crate) open spec fn kept<K: Ord>(shelf: Shelf<K>) -> bool {
    btree_map_inv(&shelf) && forall|key: K| #[trigger] shelf@.contains_key(key) ==> btree_set_inv(&shelf@[key])
}

pub(crate) open spec fn named<K>(shelf: Shelf<K>, key: K, id: u64) -> bool {
    shelf@.contains_key(key) && shelf@[key]@.contains(id)
}

pub(crate) open spec fn range_entry<T>(after: End<T>, through: End<T>, id: u64) -> Entry<T> { Entry { after, through, id } }

/// The postings were built by the functions below.
pub(crate) open spec fn whole<I: Ord, C, W: Ord, O: Order<T>, T>(p: Postings<I, C, W, O, T>) -> bool {
    &&& btree_set_inv(&p.all)
    &&& btree_set_inv(&p.residual)
    &&& kept(p.by_id)
    &&& forall|x: (C, Shelf<W>)| #[trigger] p.by_values@.contains(x) ==> kept(x.1)
    &&& forall|x: (O, Tree<T>)| #[trigger] p.ranges@.contains(x) ==> sound::<T, O>(x.0, x.1)
}

/// The interest is listed under its shape.
pub(crate) open spec fn posted<I: Ord, C, W: Ord, O: Order<T>, T>(
    p: Postings<I, C, W, O, T>, shape: Shape<I, C, W, O, T>, id: u64,
) -> bool {
    &&& p.all@.contains(id)
    &&& match shape {
        Shape::Ids(keys) => forall|i: int| 0 <= i < keys@.len() ==> named(p.by_id, #[trigger] keys@[i], id),
        Shape::Values { columns, values } => exists|x: (C, Shelf<W>)|
            #[trigger] p.by_values@.contains(x) && x.0 == columns && named(x.1, values, id),
        Shape::Range { order, after, through } => exists|x: (O, Tree<T>)|
            #[trigger] p.ranges@.contains(x) && x.0 == order && has(x.1, range_entry(after, through, id)),
        Shape::Residual => p.residual@.contains(id),
    }
}

/// One of the images of a row meets the shape.
pub(crate) open spec fn meets<I, C, W, O: Order<T>, T, R: Row<C, W, O, T>>(
    shape: Shape<I, C, W, O, T>, id: u64, row: I, images: Seq<R>,
) -> bool {
    match shape {
        Shape::Ids(keys) => keys@.contains(row),
        Shape::Values { columns, values } => exists|i: int| 0 <= i < images.len() && #[trigger] images[i].values_of(columns) == values,
        Shape::Range { order, after, through } => exists|i: int| 0 <= i < images.len()
            && holds(order, range_entry(after, through, id), #[trigger] images[i].position_of(order)),
        Shape::Residual => true,
    }
}

pub(crate) open spec fn told(found: Found<'_>, id: u64) -> bool {
    found.ids@.contains(id) || exists|set: &Ids| #[trigger] found.sets@.contains(set) && set@.contains(id)
}

pub(crate) open spec fn grown(before: Found<'_>, after: Found<'_>) -> bool {
    forall|id: u64| #[trigger] told(before, id) ==> told(after, id)
}

pub(crate) open spec fn sorted<K: Ord, I: Ord, C, W: Ord, O: Order<T>, T>(map: BTreeMap<K, Postings<I, C, W, O, T>>) -> bool {
    btree_map_inv(&map) && forall|key: K| #[trigger] map@.contains_key(key) ==> whole(map@[key])
}

pub(crate) open spec fn placed<K, I: Ord, C, W: Ord, O: Order<T>, T>(
    map: BTreeMap<K, Postings<I, C, W, O, T>>, key: K, shape: Shape<I, C, W, O, T>, id: u64,
) -> bool {
    map@.contains_key(key) && posted(map@[key], shape, id)
}

pub(crate) open spec fn stands<K: Ord, I: Ord, C, W: Ord, O: Order<T>, T>(table: Table<K, I, C, W, O, T>) -> bool {
    whole(table.every) && sorted(table.places) && sorted(table.families)
}

/// The interest is listed at every one of its destinations.
pub(crate) open spec fn listed<K, I: Ord, C, W: Ord, O: Order<T>, T>(
    table: Table<K, I, C, W, O, T>, to: Destinations<K>, shape: Shape<I, C, W, O, T>, id: u64,
) -> bool {
    &&& to.every ==> posted(table.every, shape, id)
    &&& forall|i: int| 0 <= i < to.places@.len() ==> placed(table.places, #[trigger] to.places@[i], shape, id)
    &&& forall|i: int| 0 <= i < to.families@.len() ==> placed(table.families, #[trigger] to.families@[i], shape, id)
}

/// A place lies at one of the destinations.
pub(crate) open spec fn reads<K>(to: Destinations<K>, place: K, family: K) -> bool {
    to.every || to.places@.contains(place) || to.families@.contains(family)
}

proof fn pushed<A>(s: Seq<A>, x: A)
    ensures forall|y: A| #[trigger] s.push(x).contains(y) == (s.contains(y) || y == x),
{
    assert(s.push(x)[s.len() as int] == x);
    assert forall|y: A| #[trigger] s.push(x).contains(y) == (s.contains(y) || y == x) by {
        if s.contains(y) {
            let i = choose|i: int| 0 <= i < s.len() && s[i] == y;
            assert(s.push(x)[i] == y);
        }
        if s.push(x).contains(y) && y != x {
            let i = choose|i: int| 0 <= i < s.push(x).len() && s.push(x)[i] == y;
            assert(s[i] == y);
        }
    }
}

/// Taking one item out by putting the last in its place takes no other.
proof fn swapped_out<A>(old: Seq<A>, at: int, new: Seq<A>)
    requires 0 <= at < old.len(), new == old.update(at, old.last()).drop_last(),
    ensures
        forall|y: A| #[trigger] old.contains(y) ==> y == old[at] || new.contains(y),
        forall|y: A| #[trigger] new.contains(y) ==> old.contains(y),
{
    assert forall|y: A| #[trigger] old.contains(y) implies y == old[at] || new.contains(y) by {
        let i = choose|i: int| 0 <= i < old.len() && old[i] == y;
        if i != at {
            let j = if i == old.len() - 1 { at } else { i };
            assert(new[j] == y);
        }
    }
    assert forall|y: A| #[trigger] new.contains(y) implies old.contains(y) by {
        let j = choose|j: int| 0 <= j < new.len() && new[j] == y;
        assert(old[if j == at { old.len() - 1 } else { j }] == y);
    }
}

}

/// A key that the index holds a copy of.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) trait Key: Sized {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == *self))]
    fn copy(&self) -> Self;

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (*self == *other)))]
    fn same(&self, other: &Self) -> bool;
}

/// Reads one image of a row.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) trait Image<C, W, O, T>: Row<C, W, O, T> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.values_of(*columns)))]
    fn values(&self, columns: &C) -> W;

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.position_of(*order)))]
    fn position(&self, order: &O) -> T;
}

/// Lists an id under a key. Nothing else leaves its place.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires plain::<K>(), kept(*old(shelf)),
    ensures
        kept(*final(shelf)), named(*final(shelf), key, id),
        forall|k: K, other: u64| #[trigger] named(*old(shelf), k, other) ==> named(*final(shelf), k, other),
))]
pub(super) fn file<K: Ord>(shelf: &mut Shelf<K>, key: K, id: u64) {
    #[cfg(verus_keep_ghost)]
    proof! { numbers_are_plain(); }
    match shelf.get_mut(&key) {
        Some(ids) => { ids.insert(id); }
        None => {
            let mut ids = BTreeSet::new();
            ids.insert(id);
            shelf.insert(key, ids);
        }
    }
}

/// Strikes an id from a key. No other id leaves its place.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires plain::<K>(), kept(*old(shelf)),
    ensures
        kept(*final(shelf)), !named(*final(shelf), *key, id),
        forall|k: K, other: u64| #[trigger] named(*old(shelf), k, other) && other != id ==> named(*final(shelf), k, other),
))]
pub(super) fn strike<K: Ord>(shelf: &mut Shelf<K>, key: &K, id: u64) {
    #[cfg(verus_keep_ghost)]
    proof! { numbers_are_plain(); }
    let emptied = match shelf.get_mut(key) {
        Some(ids) => {
            ids.remove(&id);
            ids.is_empty()
        }
        None => false,
    };
    if emptied { shelf.remove(key); }
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    requires plain::<K>(), kept(*old(shelf)),
    ensures
        kept(*final(shelf)),
        forall|i: int| 0 <= i < keys@.len() ==> named(*final(shelf), #[trigger] keys@[i], id),
        forall|k: K, other: u64| #[trigger] named(*old(shelf), k, other) ==> named(*final(shelf), k, other),
))]
pub(super) fn file_each<K: Ord + Key>(shelf: &mut Shelf<K>, keys: &Vec<K>, id: u64) {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= keys@.len(), plain::<K>(), kept(*shelf),
            forall|i: int| 0 <= i < at ==> named(*shelf, #[trigger] keys@[i], id),
            forall|k: K, other: u64| #[trigger] named(*old(shelf), k, other) ==> named(*shelf, k, other),
        decreases keys@.len() - at,
    ))]
    while at < keys.len() {
        file(shelf, keys[at].copy(), id);
        at += 1;
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    requires plain::<K>(), kept(*old(shelf)),
    ensures
        kept(*final(shelf)),
        forall|k: K, other: u64| #[trigger] named(*old(shelf), k, other) && other != id ==> named(*final(shelf), k, other),
))]
pub(super) fn strike_each<K: Ord>(shelf: &mut Shelf<K>, keys: &Vec<K>, id: u64) {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= keys@.len(), plain::<K>(), kept(*shelf),
            forall|k: K, other: u64| #[trigger] named(*old(shelf), k, other) && other != id ==> named(*shelf, k, other),
        decreases keys@.len() - at,
    ))]
    while at < keys.len() {
        strike(shelf, &keys[at], id);
        at += 1;
    }
}

/// Takes out what stands under `key`. Every other item stays.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some ==> out->Some_0.0 == *key && old(items)@.contains(out->Some_0),
    forall|x: (C, B)| #[trigger] old(items)@.contains(x) ==> out == Some(x) || final(items)@.contains(x),
    forall|x: (C, B)| #[trigger] final(items)@.contains(x) ==> old(items)@.contains(x),
))]
fn taken<C: Key, B>(items: &mut Vec<(C, B)>, key: &C) -> Option<(C, B)> {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant items@ == old(items)@,
        decreases items@.len() - at,
    ))]
    while at < items.len() {
        if items[at].0.same(key) {
            let out = items.swap_remove(at);
            #[cfg(verus_keep_ghost)]
            proof! { swapped_out(old(items)@, at as int, items@); }
            return Some(out);
        }
        at += 1;
    }
    None
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires premises::<I, W, O, T>(),
    ensures whole(out), forall|id: u64| !#[trigger] out.all@.contains(id),
))]
pub(super) fn no_postings<I: Ord, C, W: Ord, O: Order<T>, T>() -> Postings<I, C, W, O, T> {
    Postings { all: BTreeSet::new(), by_id: BTreeMap::new(), by_values: Vec::new(), ranges: Vec::new(), residual: BTreeSet::new() }
}

/// Lists an interest under its shape. Every other interest stays listed.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires premises::<I, W, O, T>(), whole(*old(p)),
    ensures
        whole(*final(p)), posted(*final(p), *shape, id),
        forall|s: Shape<I, C, W, O, T>, other: u64| #[trigger] posted(*old(p), s, other) && other != id ==> posted(*final(p), s, other),
))]
pub(super) fn post<I: Ord + Key, C: Key, W: Ord + Key, O: Order<T> + Key, T>(
    p: &mut Postings<I, C, W, O, T>, shape: &Shape<I, C, W, O, T>, id: u64,
) {
    #[cfg(verus_keep_ghost)]
    proof! { numbers_are_plain(); }
    p.all.insert(id);
    match shape {
        Shape::Ids(keys) => file_each(&mut p.by_id, keys, id),
        Shape::Values { columns, values } => {
            let held = taken(&mut p.by_values, columns);
            let (under, mut shelf) = match held { Some(held) => held, None => (columns.copy(), BTreeMap::new()) };
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost rest = p.by_values@; let ghost before = shelf; }
            file(&mut shelf, values.copy(), id);
            p.by_values.push((under, shelf));
            #[cfg(verus_keep_ghost)]
            proof! {
                pushed(rest, (*columns, shelf));
                assert(p.by_values@.contains((*columns, shelf)));
                assert forall|s: Shape<I, C, W, O, T>, other: u64| #[trigger] posted(*old(p), s, other) && other != id
                    implies posted(*p, s, other) by {
                    if let Shape::Values { columns: c, values: v } = s {
                        let x = choose|x: (C, Shelf<W>)| #[trigger] old(p).by_values@.contains(x) && x.0 == c && named(x.1, v, other);
                        if held == Some(x) { assert(named(before, v, other)); } else { assert(rest.contains(x)); }
                    }
                }
            }
        }
        Shape::Range { order, after, through } => {
            let held = taken(&mut p.ranges, order);
            let (under, tree) = match held { Some(held) => held, None => (order.copy(), None) };
            #[cfg(verus_keep_ghost)]
            proof! { assert(lawful::<T, O>(under)); }
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost rest = p.ranges@; }
            let entry = Entry { after: copied(after), through: copied(through), id };
            let now = Some(interval_tree::insert(&under, tree, entry));
            p.ranges.push((under, now));
            #[cfg(verus_keep_ghost)]
            proof! {
                pushed(rest, (*order, now));
                assert(p.ranges@.contains((*order, now)));
                assert(has(now, range_entry(*after, *through, id)));
                assert forall|s: Shape<I, C, W, O, T>, other: u64| #[trigger] posted(*old(p), s, other) && other != id
                    implies posted(*p, s, other) by {
                    if let Shape::Range { order: o, after: a, through: t } = s {
                        let e = range_entry(a, t, other);
                        let x = choose|x: (O, Tree<T>)| #[trigger] old(p).ranges@.contains(x) && x.0 == o && has(x.1, e);
                        if held == Some(x) { assert(has(now, e)); } else { assert(rest.contains(x)); }
                    }
                }
            }
        }
        Shape::Residual => { p.residual.insert(id); }
    }
}

/// Withdraws an interest. Every other interest stays listed.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires premises::<I, W, O, T>(), whole(*old(p)),
    ensures
        whole(*final(p)), !final(p).all@.contains(id),
        forall|s: Shape<I, C, W, O, T>, other: u64| #[trigger] posted(*old(p), s, other) && other != id ==> posted(*final(p), s, other),
))]
pub(super) fn withdraw<I: Ord + Key, C: Key, W: Ord + Key, O: Order<T> + Key, T>(
    p: &mut Postings<I, C, W, O, T>, shape: &Shape<I, C, W, O, T>, id: u64,
) {
    #[cfg(verus_keep_ghost)]
    proof! { numbers_are_plain(); }
    p.all.remove(&id);
    match shape {
        Shape::Ids(keys) => strike_each(&mut p.by_id, keys, id),
        Shape::Values { columns, values } => {
            let held = taken(&mut p.by_values, columns);
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost rest = p.by_values@; }
            if let Some((under, mut shelf)) = held {
                #[cfg(verus_keep_ghost)]
                proof_decl! { let ghost before = shelf; }
                strike(&mut shelf, values, id);
                #[cfg(verus_keep_ghost)]
                proof! { pushed(rest, (under, shelf)); }
                if !shelf.is_empty() { p.by_values.push((under, shelf)); }
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|s: Shape<I, C, W, O, T>, other: u64| #[trigger] posted(*old(p), s, other) && other != id
                        implies posted(*p, s, other) by {
                        if let Shape::Values { columns: c, values: v } = s {
                            let x = choose|x: (C, Shelf<W>)| #[trigger] old(p).by_values@.contains(x) && x.0 == c && named(x.1, v, other);
                            if held == Some(x) {
                                assert(named(before, v, other));
                                assert(named(shelf, v, other));
                                assert(p.by_values@.contains((under, shelf)));
                            } else {
                                assert(rest.contains(x));
                                assert(p.by_values@.contains(x));
                            }
                        }
                    }
                }
            }
        }
        Shape::Range { order, after, through } => {
            let held = taken(&mut p.ranges, order);
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost rest = p.ranges@; }
            if let Some((under, tree)) = held {
                #[cfg(verus_keep_ghost)]
                proof! { assert(lawful::<T, O>(under)); }
                let entry = Entry { after: copied(after), through: copied(through), id };
                let left = interval_tree::remove(&under, tree, &entry);
                #[cfg(verus_keep_ghost)]
                proof! { pushed(rest, (under, left)); }
                if left.is_some() { p.ranges.push((under, left)); }
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|s: Shape<I, C, W, O, T>, other: u64| #[trigger] posted(*old(p), s, other) && other != id
                        implies posted(*p, s, other) by {
                        if let Shape::Range { order: o, after: a, through: t } = s {
                            let e = range_entry(a, t, other);
                            let x = choose|x: (O, Tree<T>)| #[trigger] old(p).ranges@.contains(x) && x.0 == o && has(x.1, e);
                            if held == Some(x) {
                                assert(has(left, e));
                                assert(p.ranges@.contains((under, left)));
                            } else {
                                assert(rest.contains(x));
                                assert(p.ranges@.contains(x));
                            }
                        }
                    }
                }
            }
        }
        Shape::Residual => { p.residual.remove(&id); }
    }
}

/// Adds a whole set to what was found.
#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    grown(*old(found), *final(found)),
    forall|id: u64| #[trigger] ids@.contains(id) ==> told(*final(found), id),
))]
pub(super) fn tell<'a>(found: &mut Found<'a>, ids: &'a Ids) {
    #[cfg(verus_keep_ghost)]
    proof! { pushed(found.sets@, ids); }
    found.sets.push(ids);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(found.sets@.contains(ids));
        assert forall|id: u64| #[trigger] told(*old(found), id) implies told(*found, id) by {
            if !old(found).ids@.contains(id) {
                let set = choose|set: &Ids| #[trigger] old(found).sets@.contains(set) && set@.contains(id);
                assert(found.sets@.contains(set));
            }
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    requires plain::<K>(), kept(*shelf),
    ensures grown(*old(found), *final(found)), forall|id: u64| #[trigger] named(*shelf, *key, id) ==> told(*final(found), id),
))]
pub(super) fn tell_named<'a, K: Ord>(shelf: &'a Shelf<K>, key: &K, found: &mut Found<'a>) {
    if let Some(ids) = shelf.get(key) { tell(found, ids); }
}

/// Finds the interests that ask for the values of an image.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires plain::<W>(), forall|x: (C, Shelf<W>)| #[trigger] shelves@.contains(x) ==> kept(x.1),
    ensures
        grown(*old(found), *final(found)),
        forall|x: (C, Shelf<W>), id: u64| #[trigger] shelves@.contains(x) && #[trigger] named(x.1, image.values_of(x.0), id)
            ==> told(*final(found), id),
))]
fn probe_values<'a, C, W: Ord, O, T, R: Image<C, W, O, T>>(shelves: &'a Vec<(C, Shelf<W>)>, image: &R, found: &mut Found<'a>) {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= shelves@.len(), plain::<W>(), grown(*old(found), *found),
            forall|x: (C, Shelf<W>)| #[trigger] shelves@.contains(x) ==> kept(x.1),
            forall|i: int, id: u64| 0 <= i < at && #[trigger] named(shelves@[i].1, image.values_of(shelves@[i].0), id) ==> told(*found, id),
        decreases shelves@.len() - at,
    ))]
    while at < shelves.len() {
        #[cfg(verus_keep_ghost)]
        proof! { assert(shelves@.contains(shelves@[at as int])); }
        let values = image.values(&shelves[at].0);
        tell_named(&shelves[at].1, &values, found);
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|x: (C, Shelf<W>), id: u64| #[trigger] shelves@.contains(x) && #[trigger] named(x.1, image.values_of(x.0), id)
            implies told(*found, id) by {
            let i = choose|i: int| 0 <= i < shelves@.len() && shelves@[i] == x;
            assert(named(shelves@[i].1, image.values_of(shelves@[i].0), id));
        }
    }
}

/// Finds the interests whose range holds the position of an image.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        forall|order: O| #[trigger] lawful::<T, O>(order),
        forall|x: (O, Tree<T>)| #[trigger] ranges@.contains(x) ==> sound::<T, O>(x.0, x.1),
    ensures
        grown(*old(found), *final(found)),
        forall|x: (O, Tree<T>), e: Entry<T>| #[trigger] ranges@.contains(x) && #[trigger] has(x.1, e) && holds(x.0, e, image.position_of(x.0))
            ==> told(*final(found), e.id),
))]
fn probe_ranges<'a, C, W, O: Order<T>, T, R: Image<C, W, O, T>>(ranges: &Vec<(O, Tree<T>)>, image: &R, found: &mut Found<'a>) {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= ranges@.len(), grown(*old(found), *found),
            forall|order: O| #[trigger] lawful::<T, O>(order),
            forall|x: (O, Tree<T>)| #[trigger] ranges@.contains(x) ==> sound::<T, O>(x.0, x.1),
            forall|i: int, e: Entry<T>| 0 <= i < at && #[trigger] has(ranges@[i].1, e) && holds(ranges@[i].0, e, image.position_of(ranges@[i].0))
                ==> told(*found, e.id),
        decreases ranges@.len() - at,
    ))]
    while at < ranges.len() {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(ranges@.contains(ranges@[at as int]));
            assert(lawful::<T, O>(ranges@[at as int].0));
        }
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = *found; }
        let position = image.position(&ranges[at].0);
        interval_tree::probe(&ranges[at].0, &ranges[at].1, &position, &mut found.ids);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|id: u64| #[trigger] told(before, id) implies told(*found, id) by {
                if !before.ids@.contains(id) {
                    let set = choose|set: &Ids| #[trigger] before.sets@.contains(set) && set@.contains(id);
                    assert(found.sets@.contains(set));
                }
            }
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|x: (O, Tree<T>), e: Entry<T>| #[trigger] ranges@.contains(x) && #[trigger] has(x.1, e) && holds(x.0, e, image.position_of(x.0))
            implies told(*found, e.id) by {
            let i = choose|i: int| 0 <= i < ranges@.len() && ranges@[i] == x;
            assert(has(ranges@[i].1, e));
        }
    }
}

/// Finds every interest whose shape the row meets by its id or by one of its images.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires premises::<I, W, O, T>(), whole(*p),
    ensures
        grown(*old(found), *final(found)),
        forall|s: Shape<I, C, W, O, T>, id: u64| #[trigger] posted(*p, s, id) && meets(s, id, *row, images@) ==> told(*final(found), id),
))]
pub(super) fn select<'a, I: Ord, C, W: Ord, O: Order<T>, T, R: Image<C, W, O, T>>(
    p: &'a Postings<I, C, W, O, T>, row: &I, images: &Vec<R>, found: &mut Found<'a>,
) {
    tell_named(&p.by_id, row, found);
    tell(found, &p.residual);
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost first = *found; }
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= images@.len(), premises::<I, W, O, T>(), whole(*p), grown(*old(found), *found), grown(first, *found),
            forall|i: int, x: (C, Shelf<W>), id: u64| 0 <= i < at && #[trigger] p.by_values@.contains(x)
                && #[trigger] named(x.1, images@[i].values_of(x.0), id) ==> told(*found, id),
            forall|i: int, x: (O, Tree<T>), e: Entry<T>| 0 <= i < at && #[trigger] p.ranges@.contains(x) && #[trigger] has(x.1, e)
                && holds(x.0, e, #[trigger] images@[i].position_of(x.0)) ==> told(*found, e.id),
        decreases images@.len() - at,
    ))]
    while at < images.len() {
        probe_values(&p.by_values, &images[at], found);
        probe_ranges(&p.ranges, &images[at], found);
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|s: Shape<I, C, W, O, T>, id: u64| #[trigger] posted(*p, s, id) && meets(s, id, *row, images@) implies told(*found, id) by {
            match s {
                Shape::Ids(keys) => {
                    let i = choose|i: int| 0 <= i < keys@.len() && keys@[i] == *row;
                    assert(named(p.by_id, keys@[i], id));
                    assert(told(first, id));
                }
                Shape::Values { columns, values } => {
                    let x = choose|x: (C, Shelf<W>)| #[trigger] p.by_values@.contains(x) && x.0 == columns && named(x.1, values, id);
                    let i = choose|i: int| 0 <= i < images@.len() && #[trigger] images@[i].values_of(columns) == values;
                    assert(named(x.1, images@[i].values_of(x.0), id));
                }
                Shape::Range { order, after, through } => {
                    let e = range_entry(after, through, id);
                    let x = choose|x: (O, Tree<T>)| #[trigger] p.ranges@.contains(x) && x.0 == order && has(x.1, e);
                    let i = choose|i: int| 0 <= i < images@.len() && holds(order, e, #[trigger] images@[i].position_of(order));
                    assert(has(x.1, e) && holds(x.0, e, images@[i].position_of(x.0)));
                }
                Shape::Residual => { assert(told(first, id)); }
            }
        }
    }
}

/// Lists an interest under its shape at each of the keys.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires premises::<I, W, O, T>(), plain::<K>(), sorted(*old(map)),
    ensures
        sorted(*final(map)),
        forall|i: int| 0 <= i < keys@.len() ==> placed(*final(map), #[trigger] keys@[i], *shape, id),
        forall|k: K, s: Shape<I, C, W, O, T>, other: u64| #[trigger] placed(*old(map), k, s, other) && other != id ==> placed(*final(map), k, s, other),
))]
fn post_each<K: Ord + Key, I: Ord + Key, C: Key, W: Ord + Key, O: Order<T> + Key, T>(
    map: &mut BTreeMap<K, Postings<I, C, W, O, T>>, keys: &Vec<K>, shape: &Shape<I, C, W, O, T>, id: u64,
) {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= keys@.len(), premises::<I, W, O, T>(), plain::<K>(), sorted(*map),
            forall|i: int| 0 <= i < at ==> placed(*map, #[trigger] keys@[i], *shape, id),
            forall|k: K, s: Shape<I, C, W, O, T>, other: u64| #[trigger] placed(*old(map), k, s, other) && other != id ==> placed(*map, k, s, other),
        decreases keys@.len() - at,
    ))]
    while at < keys.len() {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = *map; }
        let held = map.remove(&keys[at]);
        let mut postings = match held { Some(held) => held, None => no_postings() };
        post(&mut postings, shape, id);
        map.insert(keys[at].copy(), postings);
        #[cfg(verus_keep_ghost)]
        proof! {
            let key = keys@[at as int];
            assert(placed(*map, key, *shape, id));
            assert forall|i: int| 0 <= i < at implies placed(*map, #[trigger] keys@[i], *shape, id) by {
                assert(placed(before, keys@[i], *shape, id));
            }
            assert forall|k: K, s: Shape<I, C, W, O, T>, other: u64| #[trigger] placed(*old(map), k, s, other) && other != id
                implies placed(*map, k, s, other) by {
                assert(placed(before, k, s, other));
            }
        }
        at += 1;
    }
}

/// Withdraws an interest from each of the keys.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires premises::<I, W, O, T>(), plain::<K>(), sorted(*old(map)),
    ensures
        sorted(*final(map)),
        forall|k: K, s: Shape<I, C, W, O, T>, other: u64| #[trigger] placed(*old(map), k, s, other) && other != id ==> placed(*final(map), k, s, other),
))]
fn withdraw_each<K: Ord + Key, I: Ord + Key, C: Key, W: Ord + Key, O: Order<T> + Key, T>(
    map: &mut BTreeMap<K, Postings<I, C, W, O, T>>, keys: &Vec<K>, shape: &Shape<I, C, W, O, T>, id: u64,
) {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= keys@.len(), premises::<I, W, O, T>(), plain::<K>(), sorted(*map),
            forall|k: K, s: Shape<I, C, W, O, T>, other: u64| #[trigger] placed(*old(map), k, s, other) && other != id ==> placed(*map, k, s, other),
        decreases keys@.len() - at,
    ))]
    while at < keys.len() {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = *map; }
        if let Some(held) = map.remove(&keys[at]) {
            let mut postings = held;
            withdraw(&mut postings, shape, id);
            if !postings.all.is_empty() { map.insert(keys[at].copy(), postings); }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|k: K, s: Shape<I, C, W, O, T>, other: u64| #[trigger] placed(before, k, s, other) && other != id
                    implies placed(*map, k, s, other) by {
                    if k == keys@[at as int] {
                        assert(posted(held, s, other));
                        assert(posted(postings, s, other));
                        assert(postings.all@.contains(other));
                    }
                }
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|k: K, s: Shape<I, C, W, O, T>, other: u64| #[trigger] placed(*old(map), k, s, other) && other != id
                implies placed(*map, k, s, other) by {
                assert(placed(before, k, s, other));
            }
        }
        at += 1;
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires premises::<I, W, O, T>(), plain::<K>(),
    ensures stands(out), forall|id: u64| !#[trigger] out.every.all@.contains(id),
))]
pub(super) fn no_table<K: Ord, I: Ord, C, W: Ord, O: Order<T>, T>() -> Table<K, I, C, W, O, T> {
    Table { every: no_postings(), places: BTreeMap::new(), families: BTreeMap::new() }
}

/// Lists an interest at its destinations. Every other interest stays listed at its own.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires premises::<I, W, O, T>(), plain::<K>(), stands(*old(table)),
    ensures
        stands(*final(table)), listed(*final(table), *to, *shape, id),
        forall|d: Destinations<K>, s: Shape<I, C, W, O, T>, other: u64| #[trigger] listed(*old(table), d, s, other) && other != id
            ==> listed(*final(table), d, s, other),
))]
pub(super) fn enlist<K: Ord + Key, I: Ord + Key, C: Key, W: Ord + Key, O: Order<T> + Key, T>(
    table: &mut Table<K, I, C, W, O, T>, to: &Destinations<K>, shape: &Shape<I, C, W, O, T>, id: u64,
) {
    if to.every { post(&mut table.every, shape, id); }
    post_each(&mut table.places, &to.places, shape, id);
    post_each(&mut table.families, &to.families, shape, id);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|d: Destinations<K>, s: Shape<I, C, W, O, T>, other: u64| #[trigger] listed(*old(table), d, s, other) && other != id
            implies listed(*table, d, s, other) by {
            assert forall|i: int| 0 <= i < d.places@.len() implies placed(table.places, #[trigger] d.places@[i], s, other) by {
                assert(placed(old(table).places, d.places@[i], s, other));
            }
            assert forall|i: int| 0 <= i < d.families@.len() implies placed(table.families, #[trigger] d.families@[i], s, other) by {
                assert(placed(old(table).families, d.families@[i], s, other));
            }
        }
    }
}

/// Withdraws an interest from its destinations. Every other interest stays listed at its own.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires premises::<I, W, O, T>(), plain::<K>(), stands(*old(table)),
    ensures
        stands(*final(table)),
        forall|d: Destinations<K>, s: Shape<I, C, W, O, T>, other: u64| #[trigger] listed(*old(table), d, s, other) && other != id
            ==> listed(*final(table), d, s, other),
))]
pub(super) fn delist<K: Ord + Key, I: Ord + Key, C: Key, W: Ord + Key, O: Order<T> + Key, T>(
    table: &mut Table<K, I, C, W, O, T>, to: &Destinations<K>, shape: &Shape<I, C, W, O, T>, id: u64,
) {
    if to.every { withdraw(&mut table.every, shape, id); }
    withdraw_each(&mut table.places, &to.places, shape, id);
    withdraw_each(&mut table.families, &to.families, shape, id);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|d: Destinations<K>, s: Shape<I, C, W, O, T>, other: u64| #[trigger] listed(*old(table), d, s, other) && other != id
            implies listed(*table, d, s, other) by {
            assert forall|i: int| 0 <= i < d.places@.len() implies placed(table.places, #[trigger] d.places@[i], s, other) by {
                assert(placed(old(table).places, d.places@[i], s, other));
            }
            assert forall|i: int| 0 <= i < d.families@.len() implies placed(table.families, #[trigger] d.families@[i], s, other) by {
                assert(placed(old(table).families, d.families@[i], s, other));
            }
        }
    }
}

/// Finds the interests of one destination: those that the row meets, or all of them where no image of it is known.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires premises::<I, W, O, T>(), whole(*p),
    ensures
        grown(*old(found), *final(found)),
        forall|s: Shape<I, C, W, O, T>, id: u64| #[trigger] posted(*p, s, id)
            && (touched is None || meets(s, id, *touched->Some_0.0, touched->Some_0.1@)) ==> told(*final(found), id),
))]
fn hear<'a, I: Ord, C, W: Ord, O: Order<T>, T, R: Image<C, W, O, T>>(
    p: &'a Postings<I, C, W, O, T>, touched: Option<(&I, &Vec<R>)>, found: &mut Found<'a>,
) {
    match touched {
        Some((row, images)) => select(p, row, images, found),
        None => tell(found, &p.all),
    }
}

/// Finds every interest that a touched row of a place concerns.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires premises::<I, W, O, T>(), plain::<K>(), stands(*table),
    ensures
        grown(*old(found), *final(found)),
        forall|d: Destinations<K>, s: Shape<I, C, W, O, T>, id: u64| #[trigger] listed(*table, d, s, id) && reads(d, *place, *family)
            && (touched is None || meets(s, id, *touched->Some_0.0, touched->Some_0.1@)) ==> told(*final(found), id),
))]
pub(super) fn concerned<'a, K: Ord, I: Ord, C, W: Ord, O: Order<T>, T, R: Image<C, W, O, T>>(
    table: &'a Table<K, I, C, W, O, T>, place: &K, family: &K, touched: Option<(&I, &Vec<R>)>, found: &mut Found<'a>,
) {
    hear(&table.every, touched, found);
    if let Some(p) = table.places.get(place) { hear(p, touched, found); }
    if let Some(p) = table.families.get(family) { hear(p, touched, found); }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|d: Destinations<K>, s: Shape<I, C, W, O, T>, id: u64| #[trigger] listed(*table, d, s, id) && reads(d, *place, *family)
            && (touched is None || meets(s, id, *touched->Some_0.0, touched->Some_0.1@)) implies told(*found, id) by {
            if d.every {
                assert(posted(table.every, s, id));
            } else if d.places@.contains(*place) {
                let i = choose|i: int| 0 <= i < d.places@.len() && d.places@[i] == *place;
                assert(placed(table.places, d.places@[i], s, id));
            } else {
                let i = choose|i: int| 0 <= i < d.families@.len() && d.families@[i] == *family;
                assert(placed(table.families, d.families@[i], s, id));
            }
        }
    }
}

/// Whether every interest of a destination names the ids of its rows, so that a page may leave out every other row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out ==> forall|shape: Shape<I, C, W, O, T>, id: u64| #[trigger] posted(*p, shape, id) ==> shape is Ids,
))]
pub(super) fn only_ids<I: Ord, C, W: Ord, O: Order<T>, T>(p: &Postings<I, C, W, O, T>) -> bool {
    p.by_values.is_empty() && p.ranges.is_empty() && p.residual.is_empty()
}

/// Whether a page may read the listed places of the table alone.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out ==> forall|to: Destinations<K>, shape: Shape<I, C, W, O, T>, id: u64| #[trigger] listed(*table, to, shape, id)
        ==> !to.every && to.families@.len() == 0,
))]
pub(super) fn only_places<K, I: Ord, C, W: Ord, O: Order<T>, T>(table: &Table<K, I, C, W, O, T>) -> bool {
    let out = table.every.all.is_empty() && table.families.is_empty();
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|to: Destinations<K>, shape: Shape<I, C, W, O, T>, id: u64| #[trigger] listed(*table, to, shape, id) && out
            implies !to.every && to.families@.len() == 0 by {
            if to.families@.len() > 0 { assert(placed(table.families, to.families@[0], shape, id)); }
        }
    }
    out
}

/// Whether nothing is listed for the table, so that its entry goes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out ==> forall|to: Destinations<K>, shape: Shape<I, C, W, O, T>, id: u64| #[trigger] listed(*table, to, shape, id)
        ==> !to.every && to.places@.len() == 0 && to.families@.len() == 0,
))]
pub(super) fn unlisted<K, I: Ord, C, W: Ord, O: Order<T>, T>(table: &Table<K, I, C, W, O, T>) -> bool {
    let out = only_places(table) && table.places.is_empty();
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|to: Destinations<K>, shape: Shape<I, C, W, O, T>, id: u64| #[trigger] listed(*table, to, shape, id) && out
            implies to.places@.len() == 0 by {
            if to.places@.len() > 0 { assert(placed(table.places, to.places@[0], shape, id)); }
        }
    }
    out
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use std::cmp::Ordering;

    use super::*;

    impl Order<i32> for u8 { fn compare(&self, a: &i32, b: &i32) -> Ordering { a.cmp(b) } }
    impl Image<u8, i32, u8, i32> for i32 {
        fn values(&self, _: &u8) -> i32 { *self }
        fn position(&self, _: &u8) -> i32 { *self }
    }

    type Asked = Shape<i32, u8, i32, u8, i32>;

    fn range(order: u8, after: i32, through: i32) -> Asked {
        Shape::Range { order, after: Some(Arc::new(after)), through: Some(Arc::new(through)) }
    }

    fn found(table: &Table<u8, i32, u8, i32, u8, i32>, place: u8, row: i32, images: Vec<i32>) -> Vec<u64> {
        let mut found = Found { ids: Vec::new(), sets: Vec::new() };
        concerned(table, &place, &(place / 10), Some((&row, &images)), &mut found);
        let mut ids: BTreeSet<u64> = found.ids.into_iter().collect();
        for set in found.sets { ids.extend(set); }
        ids.into_iter().collect()
    }

    fn to(every: bool, places: &[u8], families: &[u8]) -> Destinations<u8> {
        Destinations { every, places: places.to_vec(), families: families.to_vec() }
    }

    #[test]
    fn an_interest_is_found_from_its_listing_to_its_withdrawal() {
        let interests = [
            (to(true, &[], &[]), Shape::Residual), (to(false, &[11, 12], &[]), Shape::Ids(vec![1, 2])),
            (to(false, &[12], &[2]), Shape::Values { columns: 0, values: 5 }), (to(false, &[12], &[]), Shape::Values { columns: 1, values: 5 }),
            (to(false, &[], &[1]), range(0, 4, 6)), (to(false, &[12], &[]), range(0, 5, 9)), (to(false, &[12], &[]), range(1, 0, 5)),
        ];
        let mut table = no_table();
        for ((to, shape), id) in interests.iter().zip(1..) { enlist(&mut table, to, shape, id); }
        assert_eq!(found(&table, 12, 1, vec![5]), [1, 2, 3, 4, 5, 7]);
        assert_eq!(found(&table, 12, 3, vec![5, 6]), [1, 3, 4, 5, 6, 7], "an image that left a selection counts too");
        assert_eq!(found(&table, 25, 3, vec![5]), [1, 3]);
        assert_eq!(found(&table, 31, 1, vec![5]), [1]);
        let mut all = Found { ids: Vec::new(), sets: Vec::new() };
        concerned::<_, _, _, _, _, _, i32>(&table, &11, &1, None, &mut all);
        assert_eq!(all.sets.into_iter().flatten().copied().collect::<Vec<_>>(), [1, 2, 5]);
        for ((to, shape), id) in interests.iter().zip(1..) {
            assert!(found(&table, 12, 1, vec![5, 6]).contains(&id));
            delist(&mut table, to, shape, id);
            assert!(!found(&table, 12, 1, vec![5, 6]).contains(&id));
        }
        assert!(table.every.all.is_empty() && table.places.is_empty() && table.families.is_empty());
        assert!(table.every.by_values.is_empty() && table.every.ranges.is_empty());
    }
}
