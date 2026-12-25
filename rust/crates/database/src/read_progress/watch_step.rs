//! Which touched places wake a feed that waits.
//!
//! A feed watches whole tables, places by name and places by address. Each posting stands as long as one registration of it
//! does. A touch names a place by its address, so the names are translated when a touch first asks for them, and from then on
//! a name is filed under its address as soon as it is watched and struck when it no longer is. Two names with one address
//! keep each other's wake: what is struck is the name and not the address. Verus area `feed_watch`.

#![allow(unexpected_cfgs)]
#![allow(clippy::ptr_arg, reason = "A vector shows its items to Verus without a conversion.")]

use std::collections::{BTreeMap, BTreeSet};

#[cfg(verus_keep_ghost)]
use vstd::{
    laws_cmp::{obeys_cmp, obeys_cmp_concrete_eq, obeys_cmp_ord, obeys_cmp_partial_ord, obeys_partial_cmp_spec_properties},
    laws_eq::obeys_eq_spec_properties,
    prelude::*,
    std_specs::{btree::*, cmp::{OrdSpec, PartialEqSpec, PartialOrdSpec}},
};

use super::watched::WatchChange;

/// The registrations of each posting. A posting without one is not here.
pub type Counts<K> = BTreeMap<K, usize>;
/// The watched names under each address.
pub type Names<H, K> = BTreeMap<H, BTreeSet<K>>;

/// What a feed watches of one table.
pub struct Places<K, H> {
    pub whole: usize,
    pub names: Counts<K>,
    pub digests: Counts<H>,
}

/// What a change does to the posting itself.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Edge {
    Began,
    Ended,
    Stays,
}

#[cfg(not(verus_keep_ghost))]
pub trait Placed<K, H> {}
#[cfg(not(verus_keep_ghost))]
impl<K, H, A> Placed<K, H> for A {}

#[cfg(all(verus_keep_ghost, feature = "verus"))]
#[verifier::external]
mod believed {
    vstd::prelude::verus! {
        #[verifier::external]
        impl<K, H, A> super::Placed<K, H> for A {
            uninterp spec fn address_of(&self, _name: K) -> H;
        }
    }
}

#[cfg(verus_keep_ghost)]
verus! {

broadcast use {
    vstd::laws_cmp::lemma_ref_obeys_cmp_spec,
    lemma_btree_map_get_ensures_if_obeys_cmp_concrete_eq, lemma_btree_map_get_mut_ensures_if_obeys_cmp_concrete_eq,
    lemma_btree_map_contains_key_ensures_if_obeys_cmp_concrete_eq,
    lemma_btree_map_insert_ensures_if_obeys_cmp_concrete_eq, lemma_btree_map_remove_ensures_if_obeys_cmp_concrete_eq,
};

/// Where a name lies.
pub trait Placed<K, H> {
    spec fn address_of(&self, name: K) -> H;
}

/// Two keys compare equal under their order.
pub open spec fn same<K: Ord>(a: K, b: K) -> bool { a.cmp_spec(&b) is Equal }

pub(crate) proof fn comparison<K: Ord>()
    requires obeys_cmp::<K>(),
    ensures
        forall|a: K| #[trigger] same(a, a),
        forall|a: K, b: K| #[trigger] same(a, b) ==> same(b, a),
        forall|a: K, b: K, c: K| #[trigger] same(a, b) && #[trigger] same(b, c) ==> same(a, c),
{
    reveal(obeys_cmp_ord);
    reveal(obeys_cmp_partial_ord);
    reveal(obeys_eq_spec_properties);
    reveal(obeys_partial_cmp_spec_properties);
    assert forall|a: K, b: K| #[trigger] same(a, b) == a.eq_spec(&b) by {
        assert(a.partial_cmp_spec(&b) == Some(a.cmp_spec(&b)));
    }
    assert forall|a: K| #[trigger] same(a, a) by {
        assert(a.partial_cmp_spec(&a) == Some(a.cmp_spec(&a)));
    }
}

/// Keys that tie are one key.
pub open spec fn plain<H: Ord>() -> bool { obeys_cmp::<H>() && obeys_cmp_concrete_eq::<H>() }

/// Keys have a lawful order.
pub open spec fn ordered<K: Ord>() -> bool { obeys_cmp::<K>() }

/// Clones compare equal to what they were cloned from.
pub open spec fn copies<K: Ord + Clone>() -> bool {
    forall|a: K, b: K| #[trigger] cloned(a, b) ==> same(a, b)
}

/// Names that compare equal share one address.
pub open spec fn consistent<K: Ord, H, A: Placed<K, H>>(by: A) -> bool {
    forall|a: K, b: K| #[trigger] same(a, b) ==> by.address_of(a) == by.address_of(b)
}

pub open spec fn counted<K: Ord>(counts: Counts<K>) -> bool {
    btree_map_inv(&counts) && forall|key: K| #[trigger] counts@.contains_key(key) ==> counts@[key] > 0
}

pub open spec fn has_count<K: Ord>(counts: Counts<K>, key: K) -> bool {
    exists|held: K| #[trigger] counts@.contains_key(held) && same(key, held)
}

/// The registrations of a posting.
pub open spec fn count_of<K: Ord>(counts: Counts<K>, key: K) -> int {
    if has_count(counts, key) {
        counts@[choose|held: K| #[trigger] counts@.contains_key(held) && same(key, held)] as int
    } else {
        0
    }
}

pub open spec fn kept<H: Ord, K: Ord>(names: Names<H, K>) -> bool {
    btree_map_inv(&names) && forall|at: H| #[trigger] names@.contains_key(at) ==> btree_set_inv(&names@[at])
}

pub open spec fn filed<H, K: Ord>(names: Names<H, K>, at: H, name: K) -> bool {
    names@.contains_key(at) && exists|held: K| #[trigger] names@[at]@.contains(held) && same(name, held)
}

pub open spec fn among<K: Ord>(watched: Seq<K>, name: K) -> bool {
    exists|i: int| 0 <= i < watched.len() && same(name, #[trigger] watched[i])
}

/// Exactly the watched names are filed, each under its address.
pub open spec fn mirrors<K: Ord, H, A: Placed<K, H>>(names: Names<H, K>, counts: Counts<K>, by: A) -> bool {
    forall|at: H, name: K| #[trigger] filed(names, at, name) == (has_count(counts, name) && at == by.address_of(name))
}

proof fn one_map_place<K: Ord, V>(map: BTreeMap<K, V>, key: K, held: K)
    requires obeys_cmp::<K>(), btree_map_inv(&map), map@.contains_key(held), same(key, held),
    ensures forall|other: K| #[trigger] map@.contains_key(other) && same(key, other) ==> other == held,
{
    comparison::<K>();
    assert(same(held, key));
    assert forall|other: K| #[trigger] map@.contains_key(other) && same(key, other) implies other == held by {
        assert(same(held, other));
    }
}

proof fn one_set_place<K: Ord>(set: BTreeSet<K>, key: K, held: K)
    requires obeys_cmp::<K>(), btree_set_inv(&set), set@.contains(held), same(key, held),
    ensures forall|other: K| #[trigger] set@.contains(other) && same(key, other) ==> other == held,
{
    comparison::<K>();
    assert(same(held, key));
    assert forall|other: K| #[trigger] set@.contains(other) && same(key, other) implies other == held by {
        assert(same(held, other));
    }
}

proof fn count_at<K: Ord>(counts: Counts<K>, key: K, held: K)
    requires obeys_cmp::<K>(), btree_map_inv(&counts), counts@.contains_key(held), same(key, held),
    ensures has_count(counts, key), count_of(counts, key) == counts@[held] as int,
{
    one_map_place(counts, key, held);
    let found = choose|k: K| #[trigger] counts@.contains_key(k) && same(key, k);
    assert(found == held);
}

}

/// Gives the address of a name.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub trait Address<K, H>: Placed<K, H> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.address_of(*name)))]
    fn address(&self, name: &K) -> H;
}

/// Counts a registration or its end. `None`, and nothing is changed, if the change ends what nobody registered or the count
/// is full.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ordered::<K>(), counted(*old(counts)),
    ensures
        counted(*final(counts)),
        forall|other: K| !same(other, key) ==> #[trigger] count_of(*final(counts), other) == count_of(*old(counts), other),
        out is None ==> final(counts)@ == old(counts)@
            && (if change is Register { count_of(*old(counts), key) == usize::MAX } else { count_of(*old(counts), key) == 0 }),
        out is Some ==> forall|other: K| same(other, key)
            ==> #[trigger] count_of(*final(counts), other) == count_of(*old(counts), other) + if change is Register { 1int } else { -1int },
        out == Some(Edge::Began) <==> !has_count(*old(counts), key) && has_count(*final(counts), key),
        out == Some(Edge::Ended) <==> has_count(*old(counts), key) && !has_count(*final(counts), key),
))]
pub fn count<K: Ord>(counts: &mut Counts<K>, key: K, change: WatchChange) -> Option<Edge> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost before = *counts; let ghost given = key; }
    #[cfg(verus_keep_ghost)]
    proof! { comparison::<K>(); assert(obeys_cmp::<&K>()); }
    let held = match counts.get(&key) { Some(held) => *held, None => 0 };
    #[cfg(verus_keep_ghost)]
    proof! {
        if has_count(before, given) {
            let stored = choose|stored: K| #[trigger] before@.contains_key(stored) && same(given, stored);
            one_map_place(before, given, stored);
            count_at(before, given, stored);
            assert(held == before@[stored]);
        }
        assert(held as int == count_of(before, given));
        assert forall|other: K| same(other, given) implies count_of(before, other) == held as int by {
            if has_count(before, given) {
                let stored = choose|stored: K| #[trigger] before@.contains_key(stored) && same(given, stored);
                assert(same(other, stored));
                count_at(before, other, stored);
            } else if has_count(before, other) {
                let stored = choose|stored: K| #[trigger] before@.contains_key(stored) && same(other, stored);
                assert(same(given, stored));
            }
        }
    }
    let Some(next) = change.counted(held) else { return None };
    if next == 0 {
        counts.remove(&key);
        #[cfg(verus_keep_ghost)]
        proof! {
            let stored = choose|stored: K| #[trigger] before@.contains_key(stored) && same(given, stored);
            one_map_place(before, given, stored);
            assert(counts@ == before@.remove(stored));
            assert(!has_count(*counts, given)) by {
                if has_count(*counts, given) {
                    let k = choose|k: K| #[trigger] counts@.contains_key(k) && same(given, k);
                    assert(before@.contains_key(k) && k != stored);
                }
            }
            assert forall|other: K| same(other, given) implies !has_count(*counts, other) by {
                if has_count(*counts, other) {
                    let k = choose|k: K| #[trigger] counts@.contains_key(k) && same(other, k);
                    assert(same(given, k));
                }
            }
            assert forall|other: K| !same(other, given) implies #[trigger] count_of(*counts, other) == count_of(before, other) by {
                if has_count(before, other) {
                    let k = choose|k: K| #[trigger] before@.contains_key(k) && same(other, k);
                    if k == stored { assert(same(other, given)); }
                    assert(counts@.contains_key(k));
                    count_at(before, other, k);
                    count_at(*counts, other, k);
                } else if has_count(*counts, other) {
                    let k = choose|k: K| #[trigger] counts@.contains_key(k) && same(other, k);
                    assert(before@.contains_key(k));
                }
            }
        }
        return Some(Edge::Ended);
    }
    counts.insert(key, next);
    #[cfg(verus_keep_ghost)]
    proof! {
        let placed = if has_count(before, given) {
            let stored = choose|stored: K| #[trigger] before@.contains_key(stored) && same(given, stored);
            one_map_place(before, given, stored);
            stored
        } else {
            given
        };
        assert(counts@ == before@.insert(placed, next));
        assert(same(given, placed));
        assert(counts@.contains_key(placed));
        assert(has_count(*counts, given));
        assert((held == 0) == !has_count(before, given));
        assert forall|other: K| same(other, given) implies #[trigger] count_of(*counts, other) == next as int by {
            assert(same(other, placed));
            count_at(*counts, other, placed);
        }
        assert forall|other: K| !same(other, given) implies #[trigger] count_of(*counts, other) == count_of(before, other) by {
            if has_count(before, other) {
                let k = choose|k: K| #[trigger] before@.contains_key(k) && same(other, k);
                if k == placed { assert(same(other, given)); }
                assert(counts@.contains_key(k));
                count_at(before, other, k);
                count_at(*counts, other, k);
            } else if has_count(*counts, other) {
                let k = choose|k: K| #[trigger] counts@.contains_key(k) && same(other, k);
                if k == placed { assert(same(other, given)); }
                assert(before@.contains_key(k));
            }
        }
    }
    Some(if held == 0 { Edge::Began } else { Edge::Stays })
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    requires plain::<H>(), ordered::<K>(), kept(*old(names)),
    ensures
        kept(*final(names)),
        forall|h: H, n: K| #[trigger] filed(*final(names), h, n) == (filed(*old(names), h, n) || (h == at && same(n, name))),
))]
fn file<H: Ord, K: Ord>(names: &mut Names<H, K>, at: H, name: K) {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost before = *names; let ghost given = name; }
    #[cfg(verus_keep_ghost)]
    proof! { comparison::<K>(); }
    match names.get_mut(&at) {
        Some(held) => { held.insert(name); }
        None => {
            let mut held = BTreeSet::new();
            held.insert(name);
            names.insert(at, held);
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|h: H, n: K| #[trigger] filed(*names, h, n) == (filed(before, h, n) || (h == at && same(n, given))) by {
            if h == at {
                if same(n, given) {
                    if before@.contains_key(at) {
                        if exists|k: K| #[trigger] before@[at]@.contains(k) && same(given, k) {
                            let k = choose|k: K| #[trigger] before@[at]@.contains(k) && same(given, k);
                            assert(names@[at]@.contains(k) && same(n, k));
                        } else {
                            assert(names@[at]@.contains(given));
                        }
                    } else {
                        assert(names@[at]@.contains(given));
                    }
                } else if filed(before, at, n) {
                    let k = choose|k: K| #[trigger] before@[at]@.contains(k) && same(n, k);
                    assert(names@[at]@.contains(k));
                } else if filed(*names, at, n) {
                    let k = choose|k: K| #[trigger] names@[at]@.contains(k) && same(n, k);
                    if before@.contains_key(at) {
                        if !before@[at]@.contains(k) { assert(k == given && same(n, given)); }
                    } else {
                        assert(k == given && same(n, given));
                    }
                }
            } else {
                assert(names@.contains_key(h) == before@.contains_key(h));
                if names@.contains_key(h) { assert(names@[h] == before@[h]); }
            }
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    requires plain::<H>(), ordered::<K>(), kept(*old(names)),
    ensures
        kept(*final(names)),
        forall|h: H, n: K| #[trigger] filed(*final(names), h, n) == (filed(*old(names), h, n) && !(h == *at && same(n, *name))),
))]
fn strike<H: Ord, K: Ord>(names: &mut Names<H, K>, at: &H, name: &K) {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost before = *names; }
    #[cfg(verus_keep_ghost)]
    proof! { comparison::<K>(); assert(obeys_cmp::<&K>()); }
    let emptied = match names.get_mut(at) {
        Some(held) => {
            held.remove(name);
            held.is_empty()
        }
        None => false,
    };
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost between = *names; }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|h: H, n: K| #[trigger] filed(between, h, n) == (filed(before, h, n) && !(h == *at && same(n, *name))) by {
            if h == *at && before@.contains_key(*at) {
                if exists|k: K| #[trigger] before@[*at]@.contains(k) && same(*name, k) {
                    let k = choose|k: K| #[trigger] before@[*at]@.contains(k) && same(*name, k);
                    one_set_place(before@[*at], *name, k);
                    assert(between@[*at]@ == before@[*at]@.remove(k));
                    if filed(between, *at, n) {
                        let m = choose|m: K| #[trigger] between@[*at]@.contains(m) && same(n, m);
                        assert(before@[*at]@.contains(m) && m != k);
                        if same(n, *name) { assert(same(*name, m)); }
                    } else if filed(before, *at, n) && !same(n, *name) {
                        let m = choose|m: K| #[trigger] before@[*at]@.contains(m) && same(n, m);
                        if m == k { assert(same(n, *name)); }
                        assert(between@[*at]@.contains(m));
                    }
                } else {
                    assert(between@[*at]@ == before@[*at]@);
                    if filed(before, *at, n) && same(n, *name) {
                        let m = choose|m: K| #[trigger] before@[*at]@.contains(m) && same(n, m);
                        assert(same(*name, m));
                    }
                }
            } else if h != *at {
                assert(between@.contains_key(h) == before@.contains_key(h));
                if between@.contains_key(h) { assert(between@[h] == before@[h]); }
            }
        }
    }
    if emptied { names.remove(at); }
    #[cfg(verus_keep_ghost)]
    proof! {
        if emptied {
            assert(between@.contains_key(*at) && between@[*at]@.is_empty());
            assert forall|h: H, n: K| #[trigger] filed(*names, h, n) == filed(between, h, n) by {
                if h == *at {
                    assert(!filed(between, *at, n));
                    assert(!filed(*names, *at, n));
                } else {
                    assert(names@.contains_key(h) == between@.contains_key(h));
                    if names@.contains_key(h) { assert(names@[h] == between@[h]); }
                }
            }
        }
    }
}

/// Files the watched names under their addresses.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires plain::<H>(), ordered::<K>(), copies::<K>(), consistent(*by),
    ensures
        kept(out),
        forall|h: H, n: K| #[trigger] filed(out, h, n) == (among(watched@, n) && h == by.address_of(n)),
))]
pub fn translated<K: Ord + Clone, H: Ord, A: Address<K, H>>(watched: &Vec<K>, by: &A) -> Names<H, K> {
    let mut out = BTreeMap::new();
    let mut at = 0;
    #[cfg(verus_keep_ghost)]
    proof! { comparison::<K>(); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= watched@.len(), plain::<H>(), ordered::<K>(), copies::<K>(), consistent(*by), kept(out),
            forall|h: H, n: K| #[trigger] filed(out, h, n) == (among(watched@.take(at as int), n) && h == by.address_of(n)),
        decreases watched@.len() - at,
    ))]
    while at < watched.len() {
        let name = &watched[at];
        let copy = name.clone();
        #[cfg(verus_keep_ghost)]
        proof! { assert(cloned(*name, copy)); assert(same(*name, copy)); }
        file(&mut out, by.address(name), copy);
        #[cfg(verus_keep_ghost)]
        proof! {
            comparison::<K>();
            let before = watched@.take(at as int);
            let now = watched@.take(at + 1);
            assert(now == before.push(*name));
            assert forall|n: K| #[trigger] among(now, n) == (among(before, n) || same(n, *name)) by {
                if among(before, n) {
                    let i = choose|i: int| 0 <= i < before.len() && same(n, #[trigger] before[i]);
                    assert(now[i] == before[i]);
                }
                if same(n, *name) { assert(now[at as int] == *name); }
                if among(now, n) && !same(n, *name) {
                    let i = choose|i: int| 0 <= i < now.len() && same(n, #[trigger] now[i]);
                    assert(before[i] == now[i]);
                }
            }
            assert forall|h: H, n: K| #[trigger] filed(out, h, n) == (among(now, n) && h == by.address_of(n)) by {
                if same(n, *name) {
                    assert(same(n, copy));
                    assert(by.address_of(n) == by.address_of(*name));
                }
                if same(n, copy) {
                    assert(same(n, *name));
                }
            }
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(watched@.take(at as int) =~= watched@); }
    out
}

/// Carries a change of a watched name over to its address.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires plain::<H>(), ordered::<K>(), consistent(*by), kept(*old(names)),
    ensures
        kept(*final(names)),
        forall|h: H, n: K| #[trigger] filed(*final(names), h, n) == if h == by.address_of(name) && same(n, name) {
            match edge { Edge::Began => true, Edge::Ended => false, Edge::Stays => filed(*old(names), h, n) }
        } else { filed(*old(names), h, n) },
))]
pub fn follow<K: Ord, H: Ord, A: Address<K, H>>(names: &mut Names<H, K>, by: &A, name: K, edge: Edge) {
    match edge {
        Edge::Began => file(names, by.address(&name), name),
        Edge::Ended => strike(names, &by.address(&name), &name),
        Edge::Stays => {}
    }
}

/// Whether nothing of the table is watched, so that its entry goes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (p.whole == 0 && p.names@.is_empty() && p.digests@.is_empty()),
))]
pub fn idle<K, H>(p: &Places<K, H>) -> bool { p.whole == 0 && p.names.is_empty() && p.digests.is_empty() }

/// What a touch says before any name is translated.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Wake {
    Yes,
    /// Only a watched name can lie at the address.
    AskNames,
}

/// A touch without a place may have reached every place.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires plain::<H>(), btree_map_inv(&p.digests),
    ensures out is Yes <==> p.whole > 0 || place is None || p.digests@.contains_key(*place->0),
))]
pub fn wakes<K, H: Ord>(p: &Places<K, H>, place: Option<&H>) -> Wake {
    if p.whole != 0 { return Wake::Yes; }
    match place {
        None => Wake::Yes,
        Some(place) => if p.digests.contains_key(place) { Wake::Yes } else { Wake::AskNames },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires plain::<H>(), ordered::<K>(), kept(*names),
    ensures forall|name: K| #[trigger] filed(*names, *place, name) ==> out,
))]
pub fn named<K: Ord, H: Ord>(names: &Names<H, K>, place: &H) -> bool { names.contains_key(place) }

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;
    use WatchChange::{Register, Withdraw};

    /// Names that agree in their last digit share an address.
    struct LastDigit;
    impl Address<u32, u32> for LastDigit { fn address(&self, name: &u32) -> u32 { name % 10 } }

    #[test]
    fn a_name_keeps_its_address_while_a_registration_or_a_neighbour_stands() {
        let mut counts = Counts::new();
        assert_eq!(count(&mut counts, 13, Register), Some(Edge::Began));
        assert_eq!(count(&mut counts, 13, Register), Some(Edge::Stays));
        let mut names = translated(&counts.keys().copied().collect(), &LastDigit);
        let edge = count(&mut counts, 23, Register).unwrap();
        follow(&mut names, &LastDigit, 23, edge);
        for (name, stands) in [(13, true), (13, true), (23, false)] {
            let edge = count(&mut counts, name, Withdraw).unwrap();
            follow(&mut names, &LastDigit, name, edge);
            assert_eq!(named(&names, &3), stands);
        }
        assert!(names.is_empty() && counts.is_empty());
        assert_eq!(count(&mut counts, 13, Withdraw), None);
    }

    #[test]
    fn a_touch_wakes_by_table_or_address_and_asks_the_names_otherwise() {
        let mut p = Places::<u32, u32> { whole: 0, names: Counts::new(), digests: Counts::from([(3, 1)]) };
        assert_eq!(wakes(&p, Some(&3)), Wake::Yes);
        assert_eq!(wakes(&p, Some(&4)), Wake::AskNames);
        assert_eq!(wakes(&p, None), Wake::Yes);
        assert!(!idle(&p));
        p.digests.clear();
        assert!(idle(&p));
        p.whole = 1;
        assert_eq!(wakes(&p, Some(&4)), Wake::Yes);
        assert!(!idle(&p));
    }
}
