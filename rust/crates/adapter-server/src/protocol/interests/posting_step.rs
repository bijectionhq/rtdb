//! Where the interest index lists an interest, and what it finds for a touched row.
//!
//! An interest is listed under its destinations (every place, its places, its place families) and there under the shape of
//! its filter. One law holds through every addition and withdrawal of another interest: a listed interest stays listed, and
//! a row that lies at one of its destinations and meets its shape finds it. So nothing that a reader waits for is lost here.
//! What is found may be too much: the caller tests the filter itself. So an image whose cells have no order finds every
//! interest of its destinations.
//!
//! Two keys that compare equal are one key here, whatever else tells them apart: texts of one spelling may lie at two
//! addresses, and two NaNs may differ in bits that no comparison reads. The premises ([`premises`]) ask only that the order
//! of the keys and of the bounds is lawful, and that columns and orders that say the same read a row alike. Verus area
//! `interest_postings`.

#![allow(unexpected_cfgs)]
#![allow(clippy::ptr_arg, reason = "A vector shows its items to Verus without a conversion.")]

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use rtdb_value::comparison::{comparison, same};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::{laws_cmp::{obeys_cmp, obeys_cmp_concrete_eq}, prelude::*, std_specs::btree::*};

use super::interval_tree::{self, End, Entry, Order, Tree, copied};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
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

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
pub(super) trait Row<C, W, O, T> {}
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl<C, W, O, T, R> Row<C, W, O, T> for R {}

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
pub(super) trait Alike {}
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl<T> Alike for T {}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

broadcast use {
    vstd::laws_cmp::lemma_ref_obeys_cmp_spec,
    lemma_btree_set_insert_ensures_if_obeys_cmp_concrete_eq, lemma_btree_set_remove_ensures_if_obeys_cmp_concrete_eq,
};

/// What may be read from a row: its values in some columns and its position under an order, or nothing where a cell has no
/// order.
pub trait Row<C, W, O, T> {
    spec fn tells(&self, columns: C, read: Option<W>) -> bool;
    spec fn stands_at(&self, order: O, read: Option<T>) -> bool;
}

/// Whether two lists of columns, or two orders, say the same.
pub trait Alike: Sized {
    spec fn alike(&self, other: &Self) -> bool;
}

/// The keys have a lawful order.
pub(crate) open spec fn plain<K: Ord>() -> bool { obeys_cmp::<K>() }

/// To say the same is an equivalence.
pub(crate) open spec fn grouped<C: Alike>() -> bool {
    &&& forall|a: C| #[trigger] a.alike(&a)
    &&& forall|a: C, b: C| #[trigger] a.alike(&b) ==> b.alike(&a)
    &&& forall|a: C, b: C, c: C| #[trigger] a.alike(&b) && #[trigger] b.alike(&c) ==> a.alike(&c)
}

/// Orders that say the same rank two positions alike.
pub(crate) open spec fn ranks_alike<O: Order<T> + Alike, T>() -> bool {
    forall|a: O, b: O, x: T, y: T| a.alike(&b) ==> #[trigger] a.rank(x, y) == #[trigger] b.rank(x, y)
}

pub(crate) open spec fn premises<I: Ord, C: Alike, W: Ord, O: Order<T> + Alike, T>() -> bool {
    &&& plain::<I>() && plain::<W>() && grouped::<C>() && grouped::<O>() && ranks_alike::<O, T>()
    &&& forall|order: O| #[trigger] lawful::<T, O>(order)
}

/// Under columns or orders that say the same, a row reads alike.
pub(crate) open spec fn reads_alike<C: Alike, W, O: Alike, T, R: Row<C, W, O, T>>() -> bool {
    &&& forall|row: R, a: C, b: C, read: Option<W>| #[trigger] a.alike(&b) && #[trigger] row.tells(a, read) ==> row.tells(b, read)
    &&& forall|row: R, a: O, b: O, read: Option<T>| #[trigger] a.alike(&b) && #[trigger] row.stands_at(a, read) ==> row.stands_at(b, read)
}

pub(crate) proof fn numbers_are_plain()
    ensures obeys_cmp::<u64>(), obeys_cmp_concrete_eq::<u64>(),
{
    reveal(obeys_cmp);
    reveal(vstd::laws_cmp::obeys_cmp_partial_ord);
    reveal(vstd::laws_cmp::obeys_cmp_ord);
    reveal(obeys_cmp_concrete_eq);
}

pub(crate) open spec fn kept<K: Ord>(shelf: Shelf<K>) -> bool {
    btree_map_inv(&shelf) && forall|key: K| #[trigger] shelf@.contains_key(key) ==> btree_set_inv(&shelf@[key])
}

pub(crate) open spec fn named<K: Ord>(shelf: Shelf<K>, key: K, id: u64) -> bool {
    exists|held: K| #[trigger] shelf@.contains_key(held) && same(key, held) && shelf@[held]@.contains(id)
}

/// One of the keys ties with `key`.
pub(crate) open spec fn among<K: Ord>(keys: Seq<K>, key: K) -> bool {
    exists|i: int| 0 <= i < keys.len() && same(key, #[trigger] keys[i])
}

pub(crate) open spec fn range_entry<T>(after: End<T>, through: End<T>, id: u64) -> Entry<T> { Entry { after, through, id } }

/// The postings were built by the functions below.
pub(crate) open spec fn whole<I: Ord, C: Alike, W: Ord, O: Order<T> + Alike, T>(p: Postings<I, C, W, O, T>) -> bool {
    &&& btree_set_inv(&p.all)
    &&& btree_set_inv(&p.residual)
    &&& kept(p.by_id)
    &&& forall|x: (C, Shelf<W>)| #[trigger] p.by_values@.contains(x) ==> kept(x.1)
    &&& forall|x: (O, Tree<T>)| #[trigger] p.ranges@.contains(x) ==> sound::<T, O>(x.0, x.1)
}

/// The interest is listed under its shape.
pub(crate) open spec fn posted<I: Ord, C: Alike, W: Ord, O: Order<T> + Alike, T>(
    p: Postings<I, C, W, O, T>, shape: Shape<I, C, W, O, T>, id: u64,
) -> bool {
    &&& p.all@.contains(id)
    &&& match shape {
        Shape::Ids(keys) => forall|i: int| 0 <= i < keys@.len() ==> named(p.by_id, #[trigger] keys@[i], id),
        Shape::Values { columns, values } => exists|x: (C, Shelf<W>)|
            #[trigger] p.by_values@.contains(x) && x.0.alike(&columns) && named(x.1, values, id),
        Shape::Range { order, after, through } => exists|x: (O, Tree<T>)|
            #[trigger] p.ranges@.contains(x) && x.0.alike(&order) && has(x.1, range_entry(after, through, id)),
        Shape::Residual => p.residual@.contains(id),
    }
}

/// Whatever is read from the image in the columns ties with the values.
pub(crate) open spec fn asks<C, W: Ord, O, T, R: Row<C, W, O, T>>(image: R, columns: C, values: W) -> bool {
    forall|read: Option<W>| #[trigger] image.tells(columns, read) && read is Some ==> same(values, read->Some_0)
}

/// Whatever position the image has under the order, the range holds it.
pub(crate) open spec fn lies_in<C, W, O: Order<T>, T, R: Row<C, W, O, T>>(image: R, order: O, range: Entry<T>) -> bool {
    forall|read: Option<T>| #[trigger] image.stands_at(order, read) && read is Some ==> holds(order, range, read->Some_0)
}

/// One of the images of a row meets the shape.
pub(crate) open spec fn meets<I: Ord, C, W: Ord, O: Order<T>, T, R: Row<C, W, O, T>>(
    shape: Shape<I, C, W, O, T>, id: u64, row: I, images: Seq<R>,
) -> bool {
    match shape {
        Shape::Ids(keys) => among(keys@, row),
        Shape::Values { columns, values } => exists|i: int| 0 <= i < images.len() && asks(#[trigger] images[i], columns, values),
        Shape::Range { order, after, through } => exists|i: int| 0 <= i < images.len()
            && lies_in(#[trigger] images[i], order, range_entry(after, through, id)),
        Shape::Residual => true,
    }
}

pub(crate) open spec fn told(found: Found<'_>, id: u64) -> bool {
    found.ids@.contains(id) || exists|set: &Ids| #[trigger] found.sets@.contains(set) && set@.contains(id)
}

pub(crate) open spec fn grown(before: Found<'_>, after: Found<'_>) -> bool {
    forall|id: u64| #[trigger] told(before, id) ==> told(after, id)
}

pub(crate) open spec fn sorted<K: Ord, I: Ord, C: Alike, W: Ord, O: Order<T> + Alike, T>(map: BTreeMap<K, Postings<I, C, W, O, T>>) -> bool {
    btree_map_inv(&map) && forall|key: K| #[trigger] map@.contains_key(key) ==> whole(map@[key])
}

pub(crate) open spec fn placed<K: Ord, I: Ord, C: Alike, W: Ord, O: Order<T> + Alike, T>(
    map: BTreeMap<K, Postings<I, C, W, O, T>>, key: K, shape: Shape<I, C, W, O, T>, id: u64,
) -> bool {
    exists|held: K| #[trigger] map@.contains_key(held) && same(key, held) && posted(map@[held], shape, id)
}

pub(crate) open spec fn stands<K: Ord, I: Ord, C: Alike, W: Ord, O: Order<T> + Alike, T>(table: Table<K, I, C, W, O, T>) -> bool {
    whole(table.every) && sorted(table.places) && sorted(table.families)
}

/// The interest is listed at every one of its destinations.
pub(crate) open spec fn listed<K: Ord, I: Ord, C: Alike, W: Ord, O: Order<T> + Alike, T>(
    table: Table<K, I, C, W, O, T>, to: Destinations<K>, shape: Shape<I, C, W, O, T>, id: u64,
) -> bool {
    &&& to.every ==> posted(table.every, shape, id)
    &&& forall|i: int| 0 <= i < to.places@.len() ==> placed(table.places, #[trigger] to.places@[i], shape, id)
    &&& forall|i: int| 0 <= i < to.families@.len() ==> placed(table.families, #[trigger] to.families@[i], shape, id)
}

/// A place lies at one of the destinations.
pub(crate) open spec fn reads<K: Ord>(to: Destinations<K>, place: K, family: K) -> bool {
    to.every || among(to.places@, place) || among(to.families@, family)
}

/// A map holds one entry at most for the keys that tie with `key`.
pub(super) proof fn one_place<K: Ord, V>(map: BTreeMap<K, V>, key: K, held: K)
    requires obeys_cmp::<K>(), btree_map_inv(&map), map@.contains_key(held), same(key, held),
    ensures forall|other: K| #[trigger] map@.contains_key(other) && same(key, other) ==> other == held,
{
    comparison::<K>();
    assert(same(held, key));
    assert forall|other: K| #[trigger] map@.contains_key(other) && same(key, other) implies other == held by {
        assert(same(held, other));
    }
}

/// Keys that tie name the same ids.
pub(super) proof fn named_alike<K: Ord>(shelf: Shelf<K>, one: K, other: K, id: u64)
    requires obeys_cmp::<K>(), same(one, other), named(shelf, one, id),
    ensures named(shelf, other, id),
{
    comparison::<K>();
    let held = choose|held: K| #[trigger] shelf@.contains_key(held) && same(one, held) && shelf@[held]@.contains(id);
    assert(same(other, one));
    assert(same(other, held));
}

proof fn placed_alike<K: Ord, I: Ord, C: Alike, W: Ord, O: Order<T> + Alike, T>(
    map: BTreeMap<K, Postings<I, C, W, O, T>>, one: K, other: K, shape: Shape<I, C, W, O, T>, id: u64,
)
    requires obeys_cmp::<K>(), same(one, other), placed(map, one, shape, id),
    ensures placed(map, other, shape, id),
{
    comparison::<K>();
    let held = choose|held: K| #[trigger] map@.contains_key(held) && same(one, held) && posted(map@[held], shape, id);
    assert(same(other, one));
    assert(same(other, held));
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
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
pub(super) trait Key: Ord + Sized {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == *self || same(*self, out)))]
    fn copy(&self) -> Self;
}

/// What the index lists postings under and only asks whether it says the same: the columns of values, and an order.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
pub(super) trait Heading: Alike + Sized {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out.alike(self)))]
    fn repeat(&self) -> Self;

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == self.alike(other)))]
    fn agrees(&self, other: &Self) -> bool;
}

/// Reads one image of a row.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
pub(super) trait Image<C, W, O, T>: Row<C, W, O, T> {
    /// Its values in the columns, or nothing where one of them has no order.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures self.tells(*columns, out)))]
    fn values(&self, columns: &C) -> Option<W>;

    /// Its position under the order, or nothing where one of its values has no order.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures self.stands_at(*order, out)))]
    fn position(&self, order: &O) -> Option<T>;
}

/// Lists an id under a key. Nothing else leaves its place.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
    requires plain::<K>(), kept(*old(shelf)),
    ensures
        kept(*final(shelf)),
        forall|k: K| same(k, key) ==> #[trigger] named(*final(shelf), k, id),
        forall|k: K, other: u64| #[trigger] named(*old(shelf), k, other) ==> named(*final(shelf), k, other),
))]
pub(super) fn file<K: Ord>(shelf: &mut Shelf<K>, key: K, id: u64) {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { numbers_are_plain(); comparison::<K>(); }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost before = *shelf; let ghost given = key; }
    match shelf.get_mut(&key) {
        Some(ids) => { ids.insert(id); }
        None => {
            let mut ids = BTreeSet::new();
            ids.insert(id);
            shelf.insert(key, ids);
        }
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        if exists|held: K| #[trigger] before@.contains_key(held) && same(given, held) {
            let held = choose|held: K| #[trigger] before@.contains_key(held) && same(given, held);
            one_place(before, given, held);
            assert(shelf@.contains_key(held) && shelf@[held]@.contains(id));
        } else {
            assert(same(given, given));
            assert(shelf@.contains_key(given) && shelf@[given]@.contains(id));
        }
        assert(named(*shelf, given, id));
        assert forall|k: K| same(k, given) implies #[trigger] named(*shelf, k, id) by {
            assert(same(given, k));
            named_alike(*shelf, given, k, id);
        }
        assert forall|k: K, other: u64| #[trigger] named(before, k, other) implies named(*shelf, k, other) by {
            let held = choose|held: K| #[trigger] before@.contains_key(held) && same(k, held) && before@[held]@.contains(other);
            assert(shelf@.contains_key(held) && shelf@[held]@.contains(other));
        }
    }
}

/// Strikes an id from a key. No other id leaves its place.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
    requires plain::<K>(), kept(*old(shelf)),
    ensures
        kept(*final(shelf)), !named(*final(shelf), *key, id),
        forall|k: K, other: u64| #[trigger] named(*old(shelf), k, other) && other != id ==> named(*final(shelf), k, other),
))]
pub(super) fn strike<K: Ord>(shelf: &mut Shelf<K>, key: &K, id: u64) {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { numbers_are_plain(); comparison::<K>(); }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost before = *shelf; }
    let emptied = match shelf.get_mut(key) {
        Some(ids) => {
            ids.remove(&id);
            ids.is_empty()
        }
        None => false,
    };
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost between = *shelf; }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert forall|k: K, other: u64| #[trigger] named(before, k, other) && other != id implies named(between, k, other) by {
            let held = choose|held: K| #[trigger] before@.contains_key(held) && same(k, held) && before@[held]@.contains(other);
            assert(between@.contains_key(held) && between@[held]@.contains(other));
        }
        if named(between, *key, id) {
            let held = choose|held: K| #[trigger] between@.contains_key(held) && same(*key, held) && between@[held]@.contains(id);
            assert(before@.contains_key(held));
            one_place(before, *key, held);
        }
        if emptied {
            let held = choose|held: K| #[trigger] before@.contains_key(held) && same(*key, held);
            one_place(before, *key, held);
            assert(between@.contains_key(held) && between@[held]@.is_empty());
            one_place(between, *key, held);
        }
    }
    if emptied { shelf.remove(key); }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert forall|k: K, other: u64| #[trigger] named(between, k, other) implies named(*shelf, k, other) by {
            let held = choose|held: K| #[trigger] between@.contains_key(held) && same(k, held) && between@[held]@.contains(other);
            assert(!between@[held]@.is_empty());
            assert(shelf@.contains_key(held));
        }
        if named(*shelf, *key, id) {
            let held = choose|held: K| #[trigger] shelf@.contains_key(held) && same(*key, held) && shelf@[held]@.contains(id);
            assert(between@.contains_key(held) && between@[held]@.contains(id));
            assert(named(between, *key, id));
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
    requires plain::<K>(), kept(*old(shelf)),
    ensures
        kept(*final(shelf)),
        forall|i: int| 0 <= i < keys@.len() ==> named(*final(shelf), #[trigger] keys@[i], id),
        forall|k: K, other: u64| #[trigger] named(*old(shelf), k, other) ==> named(*final(shelf), k, other),
))]
pub(super) fn file_each<K: Key>(shelf: &mut Shelf<K>, keys: &Vec<K>, id: u64) {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { comparison::<K>(); assert(forall|key: K| #[trigger] same(key, key)); }
    let mut at = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            at <= keys@.len(), plain::<K>(), kept(*shelf), forall|key: K| #[trigger] same(key, key),
            forall|i: int| 0 <= i < at ==> named(*shelf, #[trigger] keys@[i], id),
            forall|k: K, other: u64| #[trigger] named(*old(shelf), k, other) ==> named(*shelf, k, other),
        decreases keys@.len() - at,
    ))]
    while at < keys.len() {
        file(shelf, keys[at].copy(), id);
        at += 1;
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
    requires plain::<K>(), kept(*old(shelf)),
    ensures
        kept(*final(shelf)),
        forall|k: K, other: u64| #[trigger] named(*old(shelf), k, other) && other != id ==> named(*final(shelf), k, other),
))]
pub(super) fn strike_each<K: Ord>(shelf: &mut Shelf<K>, keys: &Vec<K>, id: u64) {
    let mut at = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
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
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out is Some ==> out->Some_0.0.alike(key) && old(items)@.contains(out->Some_0),
    forall|x: (C, B)| #[trigger] old(items)@.contains(x) ==> out == Some(x) || final(items)@.contains(x),
    forall|x: (C, B)| #[trigger] final(items)@.contains(x) ==> old(items)@.contains(x),
))]
fn taken<C: Heading, B>(items: &mut Vec<(C, B)>, key: &C) -> Option<(C, B)> {
    let mut at = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant items@ == old(items)@,
        decreases items@.len() - at,
    ))]
    while at < items.len() {
        if items[at].0.agrees(key) {
            let out = items.swap_remove(at);
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! { swapped_out(old(items)@, at as int, items@); }
            return Some(out);
        }
        at += 1;
    }
    None
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires premises::<I, C, W, O, T>(),
    ensures whole(out), forall|id: u64| !#[trigger] out.all@.contains(id),
))]
pub(super) fn no_postings<I: Ord, C: Alike, W: Ord, O: Order<T> + Alike, T>() -> Postings<I, C, W, O, T> {
    Postings { all: BTreeSet::new(), by_id: BTreeMap::new(), by_values: Vec::new(), ranges: Vec::new(), residual: BTreeSet::new() }
}

/// Lists an interest under its shape. Every other interest stays listed.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
    requires premises::<I, C, W, O, T>(), whole(*old(p)),
    ensures
        whole(*final(p)), posted(*final(p), *shape, id),
        forall|s: Shape<I, C, W, O, T>, other: u64| #[trigger] posted(*old(p), s, other) && other != id ==> posted(*final(p), s, other),
))]
pub(super) fn post<I: Key, C: Heading, W: Key, O: Order<T> + Heading, T>(
    p: &mut Postings<I, C, W, O, T>, shape: &Shape<I, C, W, O, T>, id: u64,
) {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { numbers_are_plain(); comparison::<W>(); }
    p.all.insert(id);
    match shape {
        Shape::Ids(keys) => file_each(&mut p.by_id, keys, id),
        Shape::Values { columns, values } => {
            let held = taken(&mut p.by_values, columns);
            let (under, mut shelf) = match held { Some(held) => held, None => (columns.repeat(), BTreeMap::new()) };
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof_decl! { let ghost rest = p.by_values@; let ghost before = shelf; }
            file(&mut shelf, values.copy(), id);
            p.by_values.push((under, shelf));
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                pushed(rest, (under, shelf));
                assert(p.by_values@.contains((under, shelf)));
                comparison::<W>();
                assert(named(shelf, *values, id));
                assert forall|s: Shape<I, C, W, O, T>, other: u64| #[trigger] posted(*old(p), s, other) && other != id
                    implies posted(*p, s, other) by {
                    if let Shape::Values { columns: c, values: v } = s {
                        let x = choose|x: (C, Shelf<W>)| #[trigger] old(p).by_values@.contains(x) && x.0.alike(&c) && named(x.1, v, other);
                        if held == Some(x) {
                            assert(x.0 == under && under.alike(&c));
                            assert(named(before, v, other) && named(shelf, v, other));
                            let y = (under, shelf);
                            assert(p.by_values@.contains(y) && y.0.alike(&c) && named(y.1, v, other));
                        } else {
                            assert(rest.contains(x));
                            assert(p.by_values@.contains(x));
                        }
                    } else if let Shape::Range { order: o, after: a, through: t } = s {
                        let e = range_entry(a, t, other);
                        let x = choose|x: (O, Tree<T>)| #[trigger] old(p).ranges@.contains(x) && x.0.alike(&o) && has(x.1, e);
                        assert(p.ranges@.contains(x));
                    }
                }
            }
        }
        Shape::Range { order, after, through } => {
            let held = taken(&mut p.ranges, order);
            let (under, tree) = match held { Some(held) => held, None => (order.repeat(), None) };
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! { assert(lawful::<T, O>(under)); }
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof_decl! { let ghost rest = p.ranges@; }
            let entry = Entry { after: copied(after), through: copied(through), id };
            let now = Some(interval_tree::insert(&under, tree, entry));
            p.ranges.push((under, now));
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                pushed(rest, (under, now));
                assert(p.ranges@.contains((under, now)));
                assert(has(now, range_entry(*after, *through, id)));
                assert forall|s: Shape<I, C, W, O, T>, other: u64| #[trigger] posted(*old(p), s, other) && other != id
                    implies posted(*p, s, other) by {
                    if let Shape::Range { order: o, after: a, through: t } = s {
                        let e = range_entry(a, t, other);
                        let x = choose|x: (O, Tree<T>)| #[trigger] old(p).ranges@.contains(x) && x.0.alike(&o) && has(x.1, e);
                        if held == Some(x) {
                            assert(x.0 == under && under.alike(&o));
                            assert(has(now, e));
                            assert(p.ranges@.contains((under, now)));
                        } else {
                            assert(rest.contains(x));
                            assert(p.ranges@.contains(x));
                        }
                    }
                }
            }
        }
        Shape::Residual => { p.residual.insert(id); }
    }
}

/// Withdraws an interest. Every other interest stays listed.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
    requires premises::<I, C, W, O, T>(), whole(*old(p)),
    ensures
        whole(*final(p)), !final(p).all@.contains(id),
        forall|s: Shape<I, C, W, O, T>, other: u64| #[trigger] posted(*old(p), s, other) && other != id ==> posted(*final(p), s, other),
))]
pub(super) fn withdraw<I: Key, C: Heading, W: Key, O: Order<T> + Heading, T>(
    p: &mut Postings<I, C, W, O, T>, shape: &Shape<I, C, W, O, T>, id: u64,
) {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { numbers_are_plain(); }
    p.all.remove(&id);
    match shape {
        Shape::Ids(keys) => strike_each(&mut p.by_id, keys, id),
        Shape::Values { columns, values } => {
            let held = taken(&mut p.by_values, columns);
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof_decl! { let ghost rest = p.by_values@; }
            if let Some((under, mut shelf)) = held {
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof_decl! { let ghost before = shelf; }
                strike(&mut shelf, values, id);
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! { pushed(rest, (under, shelf)); }
                if !shelf.is_empty() { p.by_values.push((under, shelf)); }
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    assert forall|s: Shape<I, C, W, O, T>, other: u64| #[trigger] posted(*old(p), s, other) && other != id
                        implies posted(*p, s, other) by {
                        if let Shape::Values { columns: c, values: v } = s {
                            let x = choose|x: (C, Shelf<W>)| #[trigger] old(p).by_values@.contains(x) && x.0.alike(&c) && named(x.1, v, other);
                            if held == Some(x) {
                                assert(x.0 == under && under.alike(&c));
                                assert(named(before, v, other));
                                assert(named(shelf, v, other));
                                let y = (under, shelf);
                                assert(p.by_values@.contains(y) && y.0.alike(&c) && named(y.1, v, other));
                            } else {
                                assert(rest.contains(x));
                                assert(p.by_values@.contains(x));
                            }
                        } else if let Shape::Range { order: o, after: a, through: t } = s {
                            let e = range_entry(a, t, other);
                            let x = choose|x: (O, Tree<T>)| #[trigger] old(p).ranges@.contains(x) && x.0.alike(&o) && has(x.1, e);
                            assert(p.ranges@.contains(x));
                        }
                    }
                }
            }
        }
        Shape::Range { order, after, through } => {
            let held = taken(&mut p.ranges, order);
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof_decl! { let ghost rest = p.ranges@; }
            if let Some((under, tree)) = held {
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! { assert(lawful::<T, O>(under)); }
                let entry = Entry { after: copied(after), through: copied(through), id };
                let left = interval_tree::remove(&under, tree, &entry);
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! { pushed(rest, (under, left)); }
                if left.is_some() { p.ranges.push((under, left)); }
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    assert forall|s: Shape<I, C, W, O, T>, other: u64| #[trigger] posted(*old(p), s, other) && other != id
                        implies posted(*p, s, other) by {
                        if let Shape::Range { order: o, after: a, through: t } = s {
                            let e = range_entry(a, t, other);
                            let x = choose|x: (O, Tree<T>)| #[trigger] old(p).ranges@.contains(x) && x.0.alike(&o) && has(x.1, e);
                            if held == Some(x) {
                                assert(x.0 == under && under.alike(&o));
                                assert(has(left, e));
                                assert(p.ranges@.contains((under, left)));
                            } else {
                                assert(rest.contains(x));
                                assert(p.ranges@.contains(x));
                            }
                        } else if let Shape::Values { columns: c, values: v } = s {
                            let x = choose|x: (C, Shelf<W>)| #[trigger] old(p).by_values@.contains(x) && x.0.alike(&c) && named(x.1, v, other);
                            assert(p.by_values@.contains(x));
                        }
                    }
                }
            }
        }
        Shape::Residual => { p.residual.remove(&id); }
    }
}

/// Adds a whole set to what was found.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(ensures
    grown(*old(found), *final(found)),
    forall|id: u64| #[trigger] ids@.contains(id) ==> told(*final(found), id),
))]
pub(super) fn tell<'a>(found: &mut Found<'a>, ids: &'a Ids) {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { pushed(found.sets@, ids); }
    found.sets.push(ids);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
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

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
    requires plain::<K>(), kept(*shelf),
    ensures grown(*old(found), *final(found)), forall|id: u64| #[trigger] named(*shelf, *key, id) ==> told(*final(found), id),
))]
pub(super) fn tell_named<'a, K: Ord>(shelf: &'a Shelf<K>, key: &K, found: &mut Found<'a>) {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert forall|a: K, b: K| #[trigger] shelf@.contains_key(a) && #[trigger] shelf@.contains_key(b) && same(*key, a) && same(*key, b)
            implies a == b by { one_place(*shelf, *key, a); }
    }
    if let Some(ids) = shelf.get(key) { tell(found, ids); }
}

/// Finds the interests that ask for the values of an image. `all` names every interest of the destination.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
    requires plain::<W>(), forall|x: (C, Shelf<W>)| #[trigger] shelves@.contains(x) ==> kept(x.1),
    ensures
        grown(*old(found), *final(found)),
        forall|x: (C, Shelf<W>), values: W, id: u64| #[trigger] shelves@.contains(x) && #[trigger] named(x.1, values, id)
            && asks(*image, x.0, values) && all@.contains(id) ==> told(*final(found), id),
))]
fn probe_values<'a, C, W: Ord, O, T, R: Image<C, W, O, T>>(
    shelves: &'a Vec<(C, Shelf<W>)>, all: &'a Ids, image: &R, found: &mut Found<'a>,
) {
    let mut at = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            at <= shelves@.len(), plain::<W>(), grown(*old(found), *found),
            forall|x: (C, Shelf<W>)| #[trigger] shelves@.contains(x) ==> kept(x.1),
            forall|i: int, values: W, id: u64| 0 <= i < at && #[trigger] named(shelves@[i].1, values, id)
                && asks(*image, shelves@[i].0, values) && all@.contains(id) ==> told(*found, id),
        decreases shelves@.len() - at,
    ))]
    while at < shelves.len() {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { assert(shelves@.contains(shelves@[at as int])); }
        match image.values(&shelves[at].0) {
            Some(values) => {
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    let (columns, shelf) = shelves@[at as int];
                    assert(image.tells(columns, Some(values)));
                    assert forall|asked: W, id: u64| #[trigger] named(shelf, asked, id) && asks(*image, columns, asked)
                        implies named(shelf, values, id) by { named_alike(shelf, asked, values, id); }
                }
                tell_named(&shelves[at].1, &values, found);
            }
            None => tell(found, all),
        }
        at += 1;
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert forall|x: (C, Shelf<W>), values: W, id: u64| #[trigger] shelves@.contains(x) && #[trigger] named(x.1, values, id)
            && asks(*image, x.0, values) && all@.contains(id) implies told(*found, id) by {
            let i = choose|i: int| 0 <= i < shelves@.len() && shelves@[i] == x;
            assert(named(shelves@[i].1, values, id));
        }
    }
}

/// Finds the interests whose range holds the position of an image. `all` names every interest of the destination.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
    requires
        forall|order: O| #[trigger] lawful::<T, O>(order),
        forall|x: (O, Tree<T>)| #[trigger] ranges@.contains(x) ==> sound::<T, O>(x.0, x.1),
    ensures
        grown(*old(found), *final(found)),
        forall|x: (O, Tree<T>), e: Entry<T>| #[trigger] ranges@.contains(x) && #[trigger] has(x.1, e) && lies_in(*image, x.0, e)
            && all@.contains(e.id) ==> told(*final(found), e.id),
))]
fn probe_ranges<'a, C, W, O: Order<T>, T, R: Image<C, W, O, T>>(
    ranges: &Vec<(O, Tree<T>)>, all: &'a Ids, image: &R, found: &mut Found<'a>,
) {
    let mut at = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            at <= ranges@.len(), grown(*old(found), *found),
            forall|order: O| #[trigger] lawful::<T, O>(order),
            forall|x: (O, Tree<T>)| #[trigger] ranges@.contains(x) ==> sound::<T, O>(x.0, x.1),
            forall|i: int, e: Entry<T>| 0 <= i < at && #[trigger] has(ranges@[i].1, e) && lies_in(*image, ranges@[i].0, e)
                && all@.contains(e.id) ==> told(*found, e.id),
        decreases ranges@.len() - at,
    ))]
    while at < ranges.len() {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert(ranges@.contains(ranges@[at as int]));
            assert(lawful::<T, O>(ranges@[at as int].0));
        }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! { let ghost before = *found; }
        match image.position(&ranges[at].0) {
            Some(position) => {
                interval_tree::probe(&ranges[at].0, &ranges[at].1, &position, &mut found.ids);
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    assert(image.stands_at(ranges@[at as int].0, Some(position)));
                    assert forall|id: u64| #[trigger] told(before, id) implies told(*found, id) by {
                        if !before.ids@.contains(id) {
                            let set = choose|set: &Ids| #[trigger] before.sets@.contains(set) && set@.contains(id);
                            assert(found.sets@.contains(set));
                        }
                    }
                }
            }
            None => tell(found, all),
        }
        at += 1;
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert forall|x: (O, Tree<T>), e: Entry<T>| #[trigger] ranges@.contains(x) && #[trigger] has(x.1, e) && lies_in(*image, x.0, e)
            && all@.contains(e.id) implies told(*found, e.id) by {
            let i = choose|i: int| 0 <= i < ranges@.len() && ranges@[i] == x;
            assert(has(ranges@[i].1, e));
        }
    }
}

/// Finds every interest whose shape the row meets by its id or by one of its images.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
    requires premises::<I, C, W, O, T>(), reads_alike::<C, W, O, T, R>(), whole(*p),
    ensures
        grown(*old(found), *final(found)),
        forall|s: Shape<I, C, W, O, T>, id: u64| #[trigger] posted(*p, s, id) && meets(s, id, *row, images@) ==> told(*final(found), id),
))]
pub(super) fn select<'a, I: Ord, C: Alike, W: Ord, O: Order<T> + Alike, T, R: Image<C, W, O, T>>(
    p: &'a Postings<I, C, W, O, T>, row: &I, images: &Vec<R>, found: &mut Found<'a>,
) {
    tell_named(&p.by_id, row, found);
    tell(found, &p.residual);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost first = *found; }
    let mut at = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            at <= images@.len(), premises::<I, C, W, O, T>(), reads_alike::<C, W, O, T, R>(), whole(*p), grown(*old(found), *found), grown(first, *found),
            forall|i: int, x: (C, Shelf<W>), values: W, id: u64| 0 <= i < at && #[trigger] p.by_values@.contains(x)
                && #[trigger] named(x.1, values, id) && asks(#[trigger] images@[i], x.0, values) && p.all@.contains(id) ==> told(*found, id),
            forall|i: int, x: (O, Tree<T>), e: Entry<T>| 0 <= i < at && #[trigger] p.ranges@.contains(x) && #[trigger] has(x.1, e)
                && lies_in(#[trigger] images@[i], x.0, e) && p.all@.contains(e.id) ==> told(*found, e.id),
        decreases images@.len() - at,
    ))]
    while at < images.len() {
        probe_values(&p.by_values, &p.all, &images[at], found);
        probe_ranges(&p.ranges, &p.all, &images[at], found);
        at += 1;
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert forall|s: Shape<I, C, W, O, T>, id: u64| #[trigger] posted(*p, s, id) && meets(s, id, *row, images@) implies told(*found, id) by {
            match s {
                Shape::Ids(keys) => {
                    let i = choose|i: int| 0 <= i < keys@.len() && same(*row, #[trigger] keys@[i]);
                    assert(named(p.by_id, keys@[i], id));
                    comparison::<I>();
                    named_alike(p.by_id, keys@[i], *row, id);
                    assert(told(first, id));
                }
                Shape::Values { columns, values } => {
                    let x = choose|x: (C, Shelf<W>)| #[trigger] p.by_values@.contains(x) && x.0.alike(&columns) && named(x.1, values, id);
                    let i = choose|i: int| 0 <= i < images@.len() && asks(#[trigger] images@[i], columns, values);
                    assert forall|read: Option<W>| #[trigger] images@[i].tells(x.0, read) && read is Some implies same(values, read->Some_0) by {
                        assert(images@[i].tells(columns, read));
                    }
                    assert(asks(images@[i], x.0, values));
                }
                Shape::Range { order, after, through } => {
                    let e = range_entry(after, through, id);
                    let x = choose|x: (O, Tree<T>)| #[trigger] p.ranges@.contains(x) && x.0.alike(&order) && has(x.1, e);
                    let i = choose|i: int| 0 <= i < images@.len() && lies_in(#[trigger] images@[i], order, e);
                    assert forall|read: Option<T>| #[trigger] images@[i].stands_at(x.0, read) && read is Some implies holds(x.0, e, read->Some_0) by {
                        let at = read->Some_0;
                        assert(images@[i].stands_at(order, read));
                        assert(holds(order, e, at));
                        if after is Some { assert(x.0.rank(at, *after->0) == order.rank(at, *after->0)); }
                        if through is Some { assert(x.0.rank(at, *through->0) == order.rank(at, *through->0)); }
                    }
                    assert(lies_in(images@[i], x.0, e));
                }
                Shape::Residual => { assert(told(first, id)); }
            }
        }
    }
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

/// What was taken out under `key` is the one entry that ties with it.
proof fn a_key_is_gone<K: Ord, V>(before: BTreeMap<K, V>, between: BTreeMap<K, V>, key: K, held: Option<V>)
    requires obeys_cmp::<K>(), btree_map_inv(&before), btree_map_remove_ensures(&before, &between, &key, held),
    ensures
        btree_map_inv(&between),
        forall|k: K| #[trigger] between@.contains_key(k) ==> before@.contains_key(k) && between@[k] == before@[k] && !same(key, k),
        forall|k: K| #[trigger] before@.contains_key(k) ==> if same(key, k) { held == Some(before@[k]) } else { between@.contains_key(k) },
{
    comparison::<K>();
    if held is Some {
        let gone = choose|k: K| #[trigger] before@.contains_key(k) && same(key, k) && before@[k] == held->Some_0 && between@ == before@.remove(k);
        one_place(before, key, gone);
    }
}

}

/// Lists an interest under its shape at each of the keys.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
    requires premises::<I, C, W, O, T>(), plain::<K>(), sorted(*old(map)),
    ensures
        sorted(*final(map)),
        forall|i: int| 0 <= i < keys@.len() ==> placed(*final(map), #[trigger] keys@[i], *shape, id),
        forall|k: K, s: Shape<I, C, W, O, T>, other: u64| #[trigger] placed(*old(map), k, s, other) && other != id ==> placed(*final(map), k, s, other),
))]
fn post_each<K: Key, I: Key, C: Heading, W: Key, O: Order<T> + Heading, T>(
    map: &mut BTreeMap<K, Postings<I, C, W, O, T>>, keys: &Vec<K>, shape: &Shape<I, C, W, O, T>, id: u64,
) {
    let mut at = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            at <= keys@.len(), premises::<I, C, W, O, T>(), plain::<K>(), sorted(*map),
            forall|i: int| 0 <= i < at ==> placed(*map, #[trigger] keys@[i], *shape, id),
            forall|k: K, s: Shape<I, C, W, O, T>, other: u64| #[trigger] placed(*old(map), k, s, other) && other != id ==> placed(*map, k, s, other),
        decreases keys@.len() - at,
    ))]
    while at < keys.len() {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! { let ghost before = *map; }
        let held = map.remove(&keys[at]);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! { let ghost between = *map; }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { a_key_is_gone(before, between, keys@[at as int], held); }
        let mut postings = match held { Some(held) => held, None => no_postings() };
        post(&mut postings, shape, id);
        let name = keys[at].copy();
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            comparison::<K>();
            assert forall|k: K| #[trigger] between@.contains_key(k) implies !same(name, k) by { assert(!same(keys@[at as int], k)); }
        }
        map.insert(name, postings);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            let key = keys@[at as int];
            assert(map@ == between@.insert(name, postings));
            assert(map@.contains_key(name) && same(key, name));
            assert(placed(*map, key, *shape, id));
            assert forall|k: K, s: Shape<I, C, W, O, T>, other: u64| #[trigger] placed(before, k, s, other) && (other != id || s == *shape)
                implies placed(*map, k, s, other) by {
                let place = choose|place: K| #[trigger] before@.contains_key(place) && same(k, place) && posted(before@[place], s, other);
                if same(key, place) {
                    assert(held == Some(before@[place]));
                    assert(posted(postings, s, other));
                    assert(same(place, key));
                    assert(same(k, key));
                    assert(same(k, name));
                } else {
                    assert(between@.contains_key(place) && place != name);
                    assert(map@.contains_key(place) && map@[place] == before@[place]);
                }
            }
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
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
    requires premises::<I, C, W, O, T>(), plain::<K>(), sorted(*old(map)),
    ensures
        sorted(*final(map)),
        forall|k: K, s: Shape<I, C, W, O, T>, other: u64| #[trigger] placed(*old(map), k, s, other) && other != id ==> placed(*final(map), k, s, other),
))]
fn withdraw_each<K: Key, I: Key, C: Heading, W: Key, O: Order<T> + Heading, T>(
    map: &mut BTreeMap<K, Postings<I, C, W, O, T>>, keys: &Vec<K>, shape: &Shape<I, C, W, O, T>, id: u64,
) {
    let mut at = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            at <= keys@.len(), premises::<I, C, W, O, T>(), plain::<K>(), sorted(*map),
            forall|k: K, s: Shape<I, C, W, O, T>, other: u64| #[trigger] placed(*old(map), k, s, other) && other != id ==> placed(*map, k, s, other),
        decreases keys@.len() - at,
    ))]
    while at < keys.len() {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! { let ghost before = *map; }
        let taken = map.remove(&keys[at]);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! { let ghost between = *map; let ghost key = keys@[at as int]; }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { comparison::<K>(); a_key_is_gone(before, between, key, taken); }
        if let Some(held) = taken {
            let mut postings = held;
            withdraw(&mut postings, shape, id);
            if !postings.all.is_empty() {
                let copy = keys[at].copy();
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof_decl! { let ghost copy_g = copy; }
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    comparison::<K>();
                    assert(same(key, copy_g));
                    assert forall|k: K| #[trigger] between@.contains_key(k) implies !same(copy_g, k) by {
                        assert(!same(key, k));
                    }
                }
                map.insert(copy, postings);
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    assert(same(key, copy_g) && map@ == between@.insert(copy_g, postings));
                }
            }
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                if !postings.all@.is_empty() {
                    assert(exists|name: K| same(key, name) && map@ == #[trigger] between@.insert(name, postings));
                }
            }
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                assert forall|k: K, s: Shape<I, C, W, O, T>, other: u64| #[trigger] placed(before, k, s, other) && other != id
                    implies placed(*map, k, s, other) by {
                    let place = choose|place: K| #[trigger] before@.contains_key(place) && same(k, place) && posted(before@[place], s, other);
                    if same(key, place) {
                        assert(posted(held, s, other));
                        assert(posted(postings, s, other));
                        assert(postings.all@.contains(other));
                        let name = choose|name: K| same(key, name) && map@ == #[trigger] between@.insert(name, postings);
                        assert(same(place, key));
                        assert(same(k, key));
                        assert(map@.contains_key(name) && same(k, name));
                    } else {
                        assert(between@.contains_key(place));
                        assert(map@.contains_key(place) && map@[place] == before@[place]);
                    }
                }
            }
        }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert forall|k: K, s: Shape<I, C, W, O, T>, other: u64| #[trigger] placed(*old(map), k, s, other) && other != id
                implies placed(*map, k, s, other) by {
                assert(placed(before, k, s, other));
                if taken is None {
                    let place = choose|place: K| #[trigger] before@.contains_key(place) && same(k, place) && posted(before@[place], s, other);
                    assert(map@.contains_key(place) && map@[place] == before@[place]);
                }
            }
        }
        at += 1;
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires premises::<I, C, W, O, T>(), plain::<K>(),
    ensures stands(out), forall|id: u64| !#[trigger] out.every.all@.contains(id),
))]
pub(super) fn no_table<K: Ord, I: Ord, C: Alike, W: Ord, O: Order<T> + Alike, T>() -> Table<K, I, C, W, O, T> {
    Table { every: no_postings(), places: BTreeMap::new(), families: BTreeMap::new() }
}

/// Lists an interest at its destinations. Every other interest stays listed at its own.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
    requires premises::<I, C, W, O, T>(), plain::<K>(), stands(*old(table)),
    ensures
        stands(*final(table)), listed(*final(table), *to, *shape, id),
        forall|d: Destinations<K>, s: Shape<I, C, W, O, T>, other: u64| #[trigger] listed(*old(table), d, s, other) && other != id
            ==> listed(*final(table), d, s, other),
))]
pub(super) fn enlist<K: Key, I: Key, C: Heading, W: Key, O: Order<T> + Heading, T>(
    table: &mut Table<K, I, C, W, O, T>, to: &Destinations<K>, shape: &Shape<I, C, W, O, T>, id: u64,
) {
    if to.every { post(&mut table.every, shape, id); }
    post_each(&mut table.places, &to.places, shape, id);
    post_each(&mut table.families, &to.families, shape, id);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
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
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
    requires premises::<I, C, W, O, T>(), plain::<K>(), stands(*old(table)),
    ensures
        stands(*final(table)),
        forall|d: Destinations<K>, s: Shape<I, C, W, O, T>, other: u64| #[trigger] listed(*old(table), d, s, other) && other != id
            ==> listed(*final(table), d, s, other),
))]
pub(super) fn delist<K: Key, I: Key, C: Heading, W: Key, O: Order<T> + Heading, T>(
    table: &mut Table<K, I, C, W, O, T>, to: &Destinations<K>, shape: &Shape<I, C, W, O, T>, id: u64,
) {
    if to.every { withdraw(&mut table.every, shape, id); }
    withdraw_each(&mut table.places, &to.places, shape, id);
    withdraw_each(&mut table.families, &to.families, shape, id);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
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
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
    requires premises::<I, C, W, O, T>(), reads_alike::<C, W, O, T, R>(), whole(*p),
    ensures
        grown(*old(found), *final(found)),
        forall|s: Shape<I, C, W, O, T>, id: u64| #[trigger] posted(*p, s, id)
            && (touched is None || meets(s, id, *touched->Some_0.0, touched->Some_0.1@)) ==> told(*final(found), id),
))]
fn hear<'a, I: Ord, C: Alike, W: Ord, O: Order<T> + Alike, T, R: Image<C, W, O, T>>(
    p: &'a Postings<I, C, W, O, T>, touched: Option<(&I, &Vec<R>)>, found: &mut Found<'a>,
) {
    match touched {
        Some((row, images)) => select(p, row, images, found),
        None => tell(found, &p.all),
    }
}

/// Finds every interest that a touched row of a place concerns.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
    requires premises::<I, C, W, O, T>(), reads_alike::<C, W, O, T, R>(), plain::<K>(), stands(*table),
    ensures
        grown(*old(found), *final(found)),
        forall|d: Destinations<K>, s: Shape<I, C, W, O, T>, id: u64| #[trigger] listed(*table, d, s, id) && reads(d, *place, *family)
            && (touched is None || meets(s, id, *touched->Some_0.0, touched->Some_0.1@)) ==> told(*final(found), id),
))]
pub(super) fn concerned<'a, K: Ord, I: Ord, C: Alike, W: Ord, O: Order<T> + Alike, T, R: Image<C, W, O, T>>(
    table: &'a Table<K, I, C, W, O, T>, place: &K, family: &K, touched: Option<(&I, &Vec<R>)>, found: &mut Found<'a>,
) {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert forall|a: K, b: K| #[trigger] table.places@.contains_key(a) && #[trigger] table.places@.contains_key(b)
            && same(*place, a) && same(*place, b) implies a == b by { one_place(table.places, *place, a); }
        assert forall|a: K, b: K| #[trigger] table.families@.contains_key(a) && #[trigger] table.families@.contains_key(b)
            && same(*family, a) && same(*family, b) implies a == b by { one_place(table.families, *family, a); }
    }
    hear(&table.every, touched, found);
    if let Some(p) = table.places.get(place) { hear(p, touched, found); }
    if let Some(p) = table.families.get(family) { hear(p, touched, found); }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert forall|d: Destinations<K>, s: Shape<I, C, W, O, T>, id: u64| #[trigger] listed(*table, d, s, id) && reads(d, *place, *family)
            && (touched is None || meets(s, id, *touched->Some_0.0, touched->Some_0.1@)) implies told(*found, id) by {
            if d.every {
                assert(posted(table.every, s, id));
            } else if among(d.places@, *place) {
                comparison::<K>();
                let i = choose|i: int| 0 <= i < d.places@.len() && same(*place, #[trigger] d.places@[i]);
                assert(placed(table.places, d.places@[i], s, id));
                placed_alike(table.places, d.places@[i], *place, s, id);
            } else {
                comparison::<K>();
                let i = choose|i: int| 0 <= i < d.families@.len() && same(*family, #[trigger] d.families@[i]);
                assert(placed(table.families, d.families@[i], s, id));
                placed_alike(table.families, d.families@[i], *family, s, id);
            }
        }
    }
}

/// Whether every interest of a destination names the ids of its rows, so that a page may leave out every other row.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out ==> forall|shape: Shape<I, C, W, O, T>, id: u64| #[trigger] posted(*p, shape, id) ==> shape is Ids,
))]
pub(super) fn only_ids<I: Ord, C: Alike, W: Ord, O: Order<T> + Alike, T>(p: &Postings<I, C, W, O, T>) -> bool {
    p.by_values.is_empty() && p.ranges.is_empty() && p.residual.is_empty()
}

/// Whether a page may read the listed places of the table alone.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out ==> forall|to: Destinations<K>, shape: Shape<I, C, W, O, T>, id: u64| #[trigger] listed(*table, to, shape, id)
        ==> !to.every && to.families@.len() == 0,
))]
pub(super) fn only_places<K: Ord, I: Ord, C: Alike, W: Ord, O: Order<T> + Alike, T>(table: &Table<K, I, C, W, O, T>) -> bool {
    let out = table.every.all.is_empty() && table.families.is_empty();
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert forall|to: Destinations<K>, shape: Shape<I, C, W, O, T>, id: u64| #[trigger] listed(*table, to, shape, id) && out
            implies !to.every && to.families@.len() == 0 by {
            if to.families@.len() > 0 { assert(placed(table.families, to.families@[0], shape, id)); }
        }
    }
    out
}

/// Whether nothing is listed for the table, so that its entry goes.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out ==> forall|to: Destinations<K>, shape: Shape<I, C, W, O, T>, id: u64| #[trigger] listed(*table, to, shape, id)
        ==> !to.every && to.places@.len() == 0 && to.families@.len() == 0,
))]
pub(super) fn unlisted<K: Ord, I: Ord, C: Alike, W: Ord, O: Order<T> + Alike, T>(table: &Table<K, I, C, W, O, T>) -> bool {
    let out = only_places(table) && table.places.is_empty();
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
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

    impl Key for i32 { fn copy(&self) -> Self { *self } }
    impl Key for u8 { fn copy(&self) -> Self { *self } }
    impl Heading for u8 {
        fn repeat(&self) -> Self { *self }
        fn agrees(&self, other: &Self) -> bool { self == other }
    }
    impl Order<i32> for u8 { fn compare(&self, a: &i32, b: &i32) -> Ordering { a.cmp(b) } }
    impl Image<u8, i32, u8, i32> for i32 {
        fn values(&self, _: &u8) -> Option<i32> { (*self >= 0).then_some(*self) }
        fn position(&self, _: &u8) -> Option<i32> { (*self >= 0).then_some(*self) }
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
        assert_eq!(found(&table, 12, 3, vec![-1]), [1, 2, 3, 4, 5, 6, 7], "an image without an order finds every interest of its destinations");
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
