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
use vstd::{laws_cmp::{obeys_cmp, obeys_cmp_concrete_eq}, pervasive::obeys_clone_eq, prelude::*, std_specs::btree::*};

use super::watched::WatchChange;

/// The registrations of each posting. A posting without one is not here.
pub(super) type Counts<K> = BTreeMap<K, usize>;
/// The watched names under each address.
pub(super) type Names<H, K> = BTreeMap<H, BTreeSet<K>>;

/// What a feed watches of one table.
pub(super) struct Places<K, H> {
    pub(super) whole: usize,
    pub(super) names: Counts<K>,
    pub(super) digests: Counts<H>,
}

/// What a change does to the posting itself.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) enum Edge {
    Began,
    Ended,
    Stays,
}

#[cfg(not(verus_keep_ghost))]
pub(super) trait Placed<K, H> {}
#[cfg(not(verus_keep_ghost))]
impl<K, H, A> Placed<K, H> for A {}

#[cfg(verus_keep_ghost)]
verus! {

broadcast use {
    lemma_btree_map_get_ensures_if_obeys_cmp_concrete_eq, lemma_btree_map_get_mut_ensures_if_obeys_cmp_concrete_eq,
    lemma_btree_map_contains_key_ensures_if_obeys_cmp_concrete_eq,
    lemma_btree_map_insert_ensures_if_obeys_cmp_concrete_eq, lemma_btree_map_remove_ensures_if_obeys_cmp_concrete_eq,
    lemma_btree_set_insert_ensures_if_obeys_cmp_concrete_eq, lemma_btree_set_remove_ensures_if_obeys_cmp_concrete_eq,
};

/// Where a name lies.
pub trait Placed<K, H> {
    spec fn address_of(&self, name: K) -> H;
}

/// Keys that tie are one key.
pub(crate) open spec fn plain<K: Ord>() -> bool { obeys_cmp::<K>() && obeys_cmp_concrete_eq::<K>() }

pub(crate) open spec fn counted<K: Ord>(counts: Counts<K>) -> bool {
    btree_map_inv(&counts) && forall|key: K| #[trigger] counts@.contains_key(key) ==> counts@[key] > 0
}

/// The registrations of a posting.
pub(crate) open spec fn count_of<K>(counts: Counts<K>, key: K) -> int {
    if counts@.contains_key(key) { counts@[key] as int } else { 0 }
}

pub(crate) open spec fn kept<H: Ord, K: Ord>(names: Names<H, K>) -> bool {
    btree_map_inv(&names) && forall|at: H| #[trigger] names@.contains_key(at) ==> btree_set_inv(&names@[at])
}

pub(crate) open spec fn filed<H, K>(names: Names<H, K>, at: H, name: K) -> bool {
    names@.contains_key(at) && names@[at]@.contains(name)
}

/// Exactly the watched names are filed, each under its address.
pub(crate) open spec fn mirrors<K, H, A: Placed<K, H>>(names: Names<H, K>, counts: Counts<K>, by: A) -> bool {
    forall|at: H, name: K| #[trigger] filed(names, at, name) == (counts@.contains_key(name) && at == by.address_of(name))
}

}

/// Gives the address of a name.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) trait Address<K, H>: Placed<K, H> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.address_of(*name)))]
    fn address(&self, name: &K) -> H;
}

/// Counts a registration or its end. `None`, and nothing is changed, if the change ends what nobody registered or the count
/// is full.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires plain::<K>(), counted(*old(counts)),
    ensures
        counted(*final(counts)),
        forall|other: K| other != key ==> #[trigger] count_of(*final(counts), other) == count_of(*old(counts), other),
        out is None ==> final(counts)@ == old(counts)@
            && (if change is Register { count_of(*old(counts), key) == usize::MAX } else { count_of(*old(counts), key) == 0 }),
        out is Some ==> count_of(*final(counts), key) == count_of(*old(counts), key) + if change is Register { 1int } else { -1int },
        out == Some(Edge::Began) <==> !old(counts)@.contains_key(key) && final(counts)@.contains_key(key),
        out == Some(Edge::Ended) <==> old(counts)@.contains_key(key) && !final(counts)@.contains_key(key),
))]
pub(super) fn count<K: Ord>(counts: &mut Counts<K>, key: K, change: WatchChange) -> Option<Edge> {
    let held = match counts.get(&key) { Some(held) => *held, None => 0 };
    let Some(next) = change.counted(held) else { return None };
    if next == 0 {
        counts.remove(&key);
        return Some(Edge::Ended);
    }
    counts.insert(key, next);
    Some(if held == 0 { Edge::Began } else { Edge::Stays })
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    requires plain::<H>(), plain::<K>(), kept(*old(names)),
    ensures
        kept(*final(names)),
        forall|h: H, n: K| #[trigger] filed(*final(names), h, n) == (filed(*old(names), h, n) || (h == at && n == name)),
))]
fn file<H: Ord, K: Ord>(names: &mut Names<H, K>, at: H, name: K) {
    match names.get_mut(&at) {
        Some(held) => { held.insert(name); }
        None => {
            let mut held = BTreeSet::new();
            held.insert(name);
            names.insert(at, held);
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    requires plain::<H>(), plain::<K>(), kept(*old(names)),
    ensures
        kept(*final(names)),
        forall|h: H, n: K| #[trigger] filed(*final(names), h, n) == (filed(*old(names), h, n) && !(h == *at && n == *name)),
))]
fn strike<H: Ord, K: Ord>(names: &mut Names<H, K>, at: &H, name: &K) {
    let emptied = match names.get_mut(at) {
        Some(held) => {
            held.remove(name);
            held.is_empty()
        }
        None => false,
    };
    if emptied { names.remove(at); }
}

/// Files the watched names under their addresses.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires plain::<H>(), plain::<K>(), obeys_clone_eq::<K>(),
    ensures
        kept(out),
        forall|h: H, n: K| #[trigger] filed(out, h, n) == (watched@.contains(n) && h == by.address_of(n)),
))]
pub(super) fn translated<K: Ord + Clone, H: Ord, A: Address<K, H>>(watched: &Vec<K>, by: &A) -> Names<H, K> {
    let mut out = BTreeMap::new();
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= watched@.len(), plain::<H>(), plain::<K>(), obeys_clone_eq::<K>(), kept(out),
            forall|h: H, n: K| #[trigger] filed(out, h, n) == (watched@.take(at as int).contains(n) && h == by.address_of(n)),
        decreases watched@.len() - at,
    ))]
    while at < watched.len() {
        let name = &watched[at];
        file(&mut out, by.address(name), name.clone());
        #[cfg(verus_keep_ghost)]
        proof! {
            let before = watched@.take(at as int);
            let now = watched@.take(at + 1);
            assert(now == before.push(*name));
            assert forall|n: K| #[trigger] now.contains(n) == (before.contains(n) || n == *name) by {
                if before.contains(n) {
                    let i = choose|i: int| 0 <= i < before.len() && before[i] == n;
                    assert(now[i] == n);
                }
                if n == *name { assert(now[at as int] == n); }
                if now.contains(n) && n != *name {
                    let i = choose|i: int| 0 <= i < now.len() && now[i] == n;
                    assert(before[i] == n);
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
    requires plain::<H>(), plain::<K>(), kept(*old(names)),
    ensures
        kept(*final(names)),
        forall|h: H, n: K| #[trigger] filed(*final(names), h, n) == if h == by.address_of(name) && n == name {
            match edge { Edge::Began => true, Edge::Ended => false, Edge::Stays => filed(*old(names), h, n) }
        } else { filed(*old(names), h, n) },
))]
pub(super) fn follow<K: Ord, H: Ord, A: Address<K, H>>(names: &mut Names<H, K>, by: &A, name: K, edge: Edge) {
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
pub(super) fn idle<K, H>(p: &Places<K, H>) -> bool { p.whole == 0 && p.names.is_empty() && p.digests.is_empty() }

/// What a touch says before any name is translated.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) enum Wake {
    Yes,
    /// Only a watched name can lie at the address.
    AskNames,
}

/// A touch without a place may have reached every place.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires plain::<H>(), btree_map_inv(&p.digests),
    ensures out is Yes <==> p.whole > 0 || place is None || p.digests@.contains_key(*place->0),
))]
pub(super) fn wakes<K, H: Ord>(p: &Places<K, H>, place: Option<&H>) -> Wake {
    if p.whole != 0 { return Wake::Yes; }
    match place {
        None => Wake::Yes,
        Some(place) => if p.digests.contains_key(place) { Wake::Yes } else { Wake::AskNames },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires plain::<H>(), plain::<K>(), kept(*names),
    ensures forall|name: K| #[trigger] filed(*names, *place, name) ==> out,
))]
pub(super) fn named<K: Ord, H: Ord>(names: &Names<H, K>, place: &H) -> bool { names.contains_key(place) }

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
