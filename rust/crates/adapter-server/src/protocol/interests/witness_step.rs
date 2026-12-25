//! Where the interest index lists a witness, and which witnesses a touch of a table must have judged again.
//!
//! A witness depends on whole tables, on places, or only on the definition of a table, and where it depends on a router, a
//! change of the router of a place concerns it as well. A listed witness stays listed until it is withdrawn, and a touch
//! that it depends on finds it. A page touches a table often, so the set of the whole table is told once: [`Told`]
//! remembers that, and the law holds of the page as a whole. Verus area `interest_postings`.

#![allow(unexpected_cfgs)]

use std::collections::{BTreeMap, BTreeSet};

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::{prelude::*, std_specs::btree::*};

use super::{interval_step::{Told, Touch, selects}, posting_step::{Found, Ids, Key, Shelf, file_each, strike_each, tell, tell_named}};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use super::posting_step::{among, grown, kept, named, named_alike, numbers_are_plain, plain, told as found_id};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use rtdb_value::comparison::{comparison, same};

/// What a witness depends on in one table.
pub(super) struct Depends<K> {
    pub(super) router: bool,
    pub(super) whole: bool,
    pub(super) places: Vec<K>,
}

/// The witnesses of one table.
pub(super) struct Watchers<K> {
    pub(super) all: Ids,
    pub(super) whole: Ids,
    pub(super) places: Shelf<K>,
    /// Those of `whole` and of `places` that depend on the router too.
    pub(super) routed: Ids,
    pub(super) routed_places: Shelf<K>,
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

broadcast use {
    lemma_btree_set_insert_ensures_if_obeys_cmp_concrete_eq, lemma_btree_set_remove_ensures_if_obeys_cmp_concrete_eq,
};

pub(crate) open spec fn watching<K: Ord>(w: Watchers<K>) -> bool {
    &&& btree_set_inv(&w.all) && btree_set_inv(&w.whole) && btree_set_inv(&w.routed)
    &&& kept(w.places) && kept(w.routed_places)
    &&& forall|id: u64| #[trigger] w.whole@.contains(id) ==> w.all@.contains(id)
    &&& forall|id: u64| #[trigger] w.routed@.contains(id) ==> w.whole@.contains(id)
}

pub(crate) open spec fn watched<K: Ord>(w: Watchers<K>, on: Depends<K>, id: u64) -> bool {
    &&& w.all@.contains(id)
    &&& on.whole ==> w.whole@.contains(id)
    &&& on.whole && on.router ==> w.routed@.contains(id)
    &&& forall|i: int| 0 <= i < on.places@.len() ==> named(w.places, #[trigger] on.places@[i], id)
    &&& on.router ==> forall|i: int| 0 <= i < on.places@.len() ==> named(w.routed_places, #[trigger] on.places@[i], id)
}

/// The touch may change what the witness saw.
pub(crate) open spec fn disturbs<K: Ord>(on: Depends<K>, touch: Touch, place: K) -> bool {
    match touch {
        Touch::Definition => true,
        Touch::Router => on.router && (on.whole || among(on.places@, place)),
        Touch::Place => on.whole || among(on.places@, place),
    }
}

/// `told` claims no set that was not found.
pub(crate) open spec fn honest<K: Ord>(w: Watchers<K>, told: Told, found: Found<'_>) -> bool {
    &&& told.all ==> forall|id: u64| #[trigger] w.all@.contains(id) ==> found_id(found, id)
    &&& told.whole ==> forall|id: u64| #[trigger] w.whole@.contains(id) ==> found_id(found, id)
    &&& told.routed ==> forall|id: u64| #[trigger] w.routed@.contains(id) ==> found_id(found, id)
}

}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires plain::<K>(),
    ensures watching(out), forall|id: u64| !#[trigger] out.all@.contains(id),
))]
pub(super) fn no_watchers<K: Ord>() -> Watchers<K> {
    Watchers { all: BTreeSet::new(), whole: BTreeSet::new(), places: BTreeMap::new(), routed: BTreeSet::new(), routed_places: BTreeMap::new() }
}

/// Lists a witness. Every other one stays listed.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
    requires plain::<K>(), watching(*old(w)),
    ensures
        watching(*final(w)), watched(*final(w), *on, id),
        forall|d: Depends<K>, other: u64| #[trigger] watched(*old(w), d, other) ==> watched(*final(w), d, other),
))]
pub(super) fn watch<K: Key>(w: &mut Watchers<K>, on: &Depends<K>, id: u64) {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { numbers_are_plain(); }
    w.all.insert(id);
    if on.whole {
        w.whole.insert(id);
        if on.router { w.routed.insert(id); }
    }
    file_each(&mut w.places, &on.places, id);
    if on.router { file_each(&mut w.routed_places, &on.places, id); }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert forall|d: Depends<K>, other: u64| #[trigger] watched(*old(w), d, other) implies watched(*w, d, other) by {
            assert forall|i: int| 0 <= i < d.places@.len() implies named(w.places, #[trigger] d.places@[i], other) by {
                assert(named(old(w).places, d.places@[i], other));
            }
            if d.router {
                assert forall|i: int| 0 <= i < d.places@.len() implies named(w.routed_places, #[trigger] d.places@[i], other) by {
                    assert(named(old(w).routed_places, d.places@[i], other));
                }
            }
        }
    }
}

/// Withdraws a witness. Every other one stays listed.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
    requires plain::<K>(), watching(*old(w)),
    ensures
        watching(*final(w)), !final(w).all@.contains(id),
        forall|d: Depends<K>, other: u64| #[trigger] watched(*old(w), d, other) && other != id ==> watched(*final(w), d, other),
))]
pub(super) fn unwatch<K: Ord>(w: &mut Watchers<K>, on: &Depends<K>, id: u64) {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { numbers_are_plain(); }
    w.all.remove(&id);
    w.whole.remove(&id);
    w.routed.remove(&id);
    strike_each(&mut w.places, &on.places, id);
    strike_each(&mut w.routed_places, &on.places, id);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert forall|d: Depends<K>, other: u64| #[trigger] watched(*old(w), d, other) && other != id implies watched(*w, d, other) by {
            assert forall|i: int| 0 <= i < d.places@.len() implies named(w.places, #[trigger] d.places@[i], other) by {
                assert(named(old(w).places, d.places@[i], other));
            }
            if d.router {
                assert forall|i: int| 0 <= i < d.places@.len() implies named(w.routed_places, #[trigger] d.places@[i], other) by {
                    assert(named(old(w).routed_places, d.places@[i], other));
                }
            }
        }
    }
}

/// Finds every witness that a touch of a table disturbs. `told` speaks of this table and of `found` alone. The place of a
/// touched definition is not read.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
    requires plain::<K>(), watching(*w), honest(*w, *old(told), *old(found)),
    ensures
        honest(*w, *final(told), *final(found)), grown(*old(found), *final(found)),
        forall|d: Depends<K>, id: u64| #[trigger] watched(*w, d, id) && disturbs(d, touch, *place) ==> found_id(*final(found), id),
))]
pub(super) fn disturbed<'a, K: Ord>(w: &'a Watchers<K>, touch: Touch, place: &K, told: &mut Told, found: &mut Found<'a>) {
    let selected = selects(touch, *told);
    if selected.all {
        tell(found, &w.all);
        told.all = true;
    }
    if selected.whole {
        match touch {
            Touch::Router => {
                tell(found, &w.routed);
                told.routed = true;
            }
            Touch::Definition | Touch::Place => {
                tell(found, &w.whole);
                told.whole = true;
            }
        }
    }
    if selected.place {
        match touch {
            Touch::Router => tell_named(&w.routed_places, place, found),
            Touch::Definition | Touch::Place => tell_named(&w.places, place, found),
        }
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert forall|d: Depends<K>, id: u64| #[trigger] watched(*w, d, id) && disturbs(d, touch, *place) implies found_id(*found, id) by {
            if !(touch is Definition) && !d.whole {
                comparison::<K>();
                let i = choose|i: int| 0 <= i < d.places@.len() && same(*place, #[trigger] d.places@[i]);
                assert(named(w.places, d.places@[i], id));
                named_alike(w.places, d.places@[i], *place, id);
                if d.router {
                    assert(named(w.routed_places, d.places@[i], id));
                    named_alike(w.routed_places, d.places@[i], *place, id);
                }
            }
        }
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    fn found(w: &Watchers<u8>, touches: &[(Touch, u8)]) -> Vec<u64> {
        let (mut told, mut found) = (Told::default(), Found { ids: Vec::new(), sets: Vec::new() });
        for (touch, place) in touches { disturbed(w, *touch, place, &mut told, &mut found); }
        found.sets.into_iter().flatten().copied().collect::<BTreeSet<_>>().into_iter().collect()
    }

    #[test]
    fn a_touch_finds_the_witnesses_that_depend_on_it() {
        let on = |router, whole, places: &[u8]| Depends { router, whole, places: places.to_vec() };
        let witnesses = [on(false, false, &[]), on(false, true, &[]), on(true, true, &[]), on(false, false, &[1]), on(true, false, &[1, 2])];
        let mut w = no_watchers();
        for (on, id) in witnesses.iter().zip(1..) { watch(&mut w, on, id); }
        assert_eq!(found(&w, &[(Touch::Definition, 0)]), [1, 2, 3, 4, 5]);
        assert_eq!(found(&w, &[(Touch::Place, 1)]), [2, 3, 4, 5]);
        assert_eq!(found(&w, &[(Touch::Router, 1)]), [3, 5]);
        assert_eq!(found(&w, &[(Touch::Router, 9), (Touch::Place, 2)]), [2, 3, 5], "a router does not stand for a place");
        for (on, id) in witnesses.iter().zip(1..) {
            unwatch(&mut w, on, id);
            assert!(!found(&w, &[(Touch::Definition, 0), (Touch::Place, 1), (Touch::Router, 2)]).contains(&id));
        }
        assert!(w.all.is_empty() && w.places.is_empty() && w.routed_places.is_empty());
    }
}
