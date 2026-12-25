//! The floors that an owner holds, one for each protection that a purge ever named, and the judgement of the units of a row.
//!
//! These are the steps on the map itself. `super` shares the map between readers, so it asks [`rises`] and [`any_rises`]
//! first and copies a shared map only where a floor rises. `verification/verus/generation_floor` mounts this file.

#![allow(unexpected_cfgs)]

use std::collections::{BTreeMap, BTreeSet};

use rtdb_value::unit_digest::GenerationUnit;

use super::floor::{Denied, GenerationFloor, floor_at, judge};
#[cfg(verus_keep_ghost)]
use super::floor::{floor_of, later_of};
#[cfg(verus_keep_ghost)]
use rtdb_value::{byte_order_keys::{arrays_are_ordered, byte_strings_are_ordered}, unit_digest::{names, one_name}};
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::{btree::*, iter::IteratorSpec}};

/// The unit of a row that is refused, and why.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Refused {
    pub(super) unit: GenerationUnit,
    pub(super) why: Denied,
}

#[cfg(verus_keep_ghost)]
verus! {

broadcast use {
    axiom_key_obeys_cmp_spec_meaning,
    lemma_btree_map_get_ensures_if_obeys_cmp_concrete_eq,
    lemma_btree_map_insert_ensures_if_obeys_cmp_concrete_eq,
};

pub type Floors = Map<[u8; 32], GenerationFloor>;

pub open spec fn raised(floors: Floors, protection: [u8; 32], minimum: GenerationFloor) -> Floors {
    if floor_of(floors, protection).first() < minimum.first() { floors.insert(protection, minimum) } else { floors }
}

/// `after` has the higher floor of the two maps for every protection.
pub open spec fn joins(after: Floors, held: Floors, others: Floors) -> bool {
    forall|p: [u8; 32]| (#[trigger] floor_of(after, p)).first() == later_of(floor_of(held, p).first(), floor_of(others, p).first())
}

/// No floor of `before` is higher in `before` than in `after`.
pub open spec fn never_lower(before: Floors, after: Floors) -> bool {
    forall|p: [u8; 32]| floor_of(before, p).first() <= (#[trigger] floor_of(after, p)).first()
}

/// Every generation that `unit` names is closed.
pub open spec fn closes(floors: Floors, unit: Seq<u8>) -> bool {
    forall|named: GenerationUnit| #[trigger] names(unit, named) ==> named.generation < floor_of(floors, named.protection).first()
}

/// One of `units` names the last generation of `protection` below `first`.
pub open spec fn closed_by(units: Set<Vec<u8>>, protection: [u8; 32], first: int) -> bool {
    exists|unit: Vec<u8>, named: GenerationUnit| #[trigger] units.contains(unit) && #[trigger] names(unit@, named)
        && named.protection == protection && first == named.generation + 1
}

/// A write that names `unit` is admitted: the floor that the predecessor answers and the one held here let it, and the
/// publication names just its generation.
pub open spec fn admitted<P: Fn(&[u8; 32]) -> GenerationFloor>(
    floors: Floors, predecessor: P, publication: Option<&BTreeMap<[u8; 32], u64>>, unit: GenerationUnit,
) -> bool {
    &&& exists|floor: GenerationFloor| #[trigger] predecessor.ensures((&unit.protection,), floor) && floor.first() <= unit.generation
    &&& floor_of(floors, unit.protection).first() <= unit.generation
    &&& publication matches Some(live) && live@.contains_key(unit.protection) && live@[unit.protection] == unit.generation
}

/// What the standard library keeps of every map and set that it makes.
pub open spec fn kept(
    floors: &BTreeMap<[u8; 32], GenerationFloor>, publication: Option<&BTreeMap<[u8; 32], u64>>, units: &BTreeSet<Vec<u8>>,
) -> bool {
    btree_map_inv(floors) && (publication matches Some(live) ==> btree_map_inv(live)) && btree_set_wf(units)
}

/// A walk of a map meets each of its entries.
pub open spec fn walks(all: Seq<(&[u8; 32], &GenerationFloor)>, floors: Floors) -> bool {
    &&& forall|k: int| 0 <= k < all.len() ==> floors.contains_key(*(#[trigger] all[k]).0) && floors[*all[k].0] == *all[k].1
    &&& forall|p: [u8; 32]| #[trigger] floors.contains_key(p) ==> exists|k: int| 0 <= k < all.len() && *(#[trigger] all[k]).0 == p
}

/// A walk of a set meets each of its units.
pub open spec fn meets(all: Seq<&Vec<u8>>, units: Set<Vec<u8>>) -> bool {
    &&& forall|k: int| 0 <= k < all.len() ==> units.contains(*(#[trigger] all[k]))
    &&& forall|unit: Vec<u8>| #[trigger] units.contains(unit) ==> exists|k: int| 0 <= k < all.len() && *(#[trigger] all[k]) == unit
}

proof fn pairs_walk(all: Seq<(&[u8; 32], &GenerationFloor)>, floors: Floors)
    requires
        forall|k: int| 0 <= k < all.len() ==> #[trigger] floors.contains_key(*all[k].0) && floors[*all[k].0] == *all[k].1,
        forall|p: [u8; 32]| #[trigger] floors.contains_key(p) ==> all.contains((&p, &floors[p])),
    ensures walks(all, floors),
{
    assert forall|k: int| 0 <= k < all.len() implies floors.contains_key(*(#[trigger] all[k]).0) && floors[*all[k].0] == *all[k].1 by {
        let _ = floors.contains_key(*all[k].0);
    }
    assert forall|p: [u8; 32]| #[trigger] floors.contains_key(p) implies
        exists|k: int| 0 <= k < all.len() && *(#[trigger] all[k]).0 == p by {
        let k = choose|k: int| 0 <= k < all.len() && all[k] == (&p, &floors[p]);
        assert(*all[k].0 == p);
    }
}

proof fn units_meet(all: Seq<&Vec<u8>>, units: Set<Vec<u8>>)
    requires all.unref().to_set() == units,
    ensures meets(all, units),
{
    all.unref().to_set_ensures();
    assert forall|k: int| 0 <= k < all.len() implies units.contains(*(#[trigger] all[k])) by {
        assert(all.unref()[k] == *all[k]);
        assert(all.unref().to_set().contains(all.unref()[k]));
    }
    assert forall|unit: Vec<u8>| #[trigger] units.contains(unit) implies
        exists|k: int| 0 <= k < all.len() && *(#[trigger] all[k]) == unit by {
        assert(all.unref().contains(unit));
        let k = choose|k: int| 0 <= k < all.unref().len() && all.unref()[k] == unit;
        assert(*all[k] == unit);
    }
}

/// Raising one floor raises no other.
proof fn raising(floors: Floors, protection: [u8; 32], minimum: GenerationFloor)
    ensures forall|p: [u8; 32]| (#[trigger] floor_of(raised(floors, protection, minimum), p)).first()
        == if p == protection { later_of(floor_of(floors, p).first(), minimum.first()) } else { floor_of(floors, p).first() },
{
}

}

/// Whether `minimum` is above the floor of `protection`. Where it is not, [`raise`] changes nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    btree_map_inv(floors) ==> out == (floor_of(floors@, *protection).first() < minimum.first()),
))]
pub(super) fn rises(floors: &BTreeMap<[u8; 32], GenerationFloor>, protection: &[u8; 32], minimum: GenerationFloor) -> bool {
    floor_at(floors, protection).raised_to(minimum).is_some()
}

/// Raises the floor of `protection` to `minimum`, and never lowers it.
#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    btree_map_inv(old(floors)) ==> btree_map_inv(final(floors)) && final(floors)@ == raised(old(floors)@, protection, minimum),
))]
pub(super) fn raise(floors: &mut BTreeMap<[u8; 32], GenerationFloor>, protection: [u8; 32], minimum: GenerationFloor) {
    #[cfg(verus_keep_ghost)]
    proof! { arrays_are_ordered::<32>(); }
    if let Some(higher) = floor_at(floors, &protection).raised_to(minimum) {
        floors.insert(protection, higher);
    }
}

/// Whether `others` has a floor above the one here. Where it has none, [`join`] changes no floor.
#[cfg_attr(verus_keep_ghost, verifier::exec_allows_no_decreases_clause)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    btree_map_inv(floors) && btree_map_inv(others) ==>
        out == (exists|p: [u8; 32]| floor_of(floors@, p).first() < (#[trigger] floor_of(others@, p)).first()),
))]
pub(super) fn any_rises(
    floors: &BTreeMap<[u8; 32], GenerationFloor>, others: &BTreeMap<[u8; 32], GenerationFloor>,
) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! { arrays_are_ordered::<32>(); }
    let entries = others.iter();
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost all = entries.remaining(); }
    #[cfg(verus_keep_ghost)]
    proof! { if btree_map_inv(others) { pairs_walk(all, others@); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq() == all,
            btree_map_inv(others) ==> walks(all, others@),
            btree_map_inv(floors) ==> forall|k: int| 0 <= k < iter.index@ ==>
                (#[trigger] all[k]).1.first() <= floor_of(floors@, *all[k].0).first(),
    ))]
    for (protection, minimum) in entries {
        if rises(floors, protection, *minimum) {
            #[cfg(verus_keep_ghost)]
            proof! {
                if btree_map_inv(floors) && btree_map_inv(others) {
                    assert(*all[iter.index@ as int].0 == *protection);
                    assert(floor_of(floors@, *protection).first() < floor_of(others@, *protection).first());
                }
            }
            return true;
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        if btree_map_inv(floors) && btree_map_inv(others) {
            assert forall|p: [u8; 32]| (#[trigger] floor_of(others@, p)).first() <= floor_of(floors@, p).first() by {
                if others@.contains_key(p) {
                    let k = choose|k: int| 0 <= k < all.len() && *(#[trigger] all[k]).0 == p;
                    assert(all[k].1.first() <= floor_of(floors@, p).first());
                }
            }
        }
    }
    false
}

/// Takes the higher floor of both maps for every protection.
#[cfg_attr(verus_keep_ghost, verifier::exec_allows_no_decreases_clause)]
#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    btree_map_inv(old(floors)) && btree_map_inv(others) ==>
        btree_map_inv(final(floors)) && joins(final(floors)@, old(floors)@, others@),
))]
pub(super) fn join(floors: &mut BTreeMap<[u8; 32], GenerationFloor>, others: &BTreeMap<[u8; 32], GenerationFloor>) {
    #[cfg(verus_keep_ghost)]
    proof! { arrays_are_ordered::<32>(); }
    let entries = others.iter();
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = entries.remaining();
        let ghost held = floors@;
        let ghost sound = btree_map_inv(&*floors) && btree_map_inv(others);
    }
    #[cfg(verus_keep_ghost)]
    proof! { if sound { pairs_walk(all, others@); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq() == all,
            sound ==> {
                &&& btree_map_inv(&*floors)
                &&& walks(all, others@)
                &&& never_lower(held, floors@)
                &&& forall|p: [u8; 32]| (#[trigger] floor_of(floors@, p)).first()
                    <= later_of(floor_of(held, p).first(), floor_of(others@, p).first())
                &&& forall|k: int| 0 <= k < iter.index@ ==>
                    (#[trigger] all[k]).1.first() <= floor_of(floors@, *all[k].0).first()
            },
    ))]
    for (protection, minimum) in entries {
        #[cfg(verus_keep_ghost)]
        proof! {
            raising(floors@, *protection, *minimum);
            if sound {
                assert(*all[iter.index@ as int].0 == *protection);
                assert(floor_of(others@, *protection) == *minimum);
            }
        }
        raise(floors, *protection, *minimum);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        if sound {
            assert forall|p: [u8; 32]| (#[trigger] floor_of(floors@, p)).first()
                == later_of(floor_of(held, p).first(), floor_of(others@, p).first()) by {
                if others@.contains_key(p) {
                    let k = choose|k: int| 0 <= k < all.len() && *(#[trigger] all[k]).0 == p;
                    assert(all[k].1.first() <= floor_of(floors@, p).first());
                }
            }
        }
    }
}

/// Closes every generation that one of `units` names, with all before it, and raises no other floor.
#[cfg_attr(verus_keep_ghost, verifier::exec_allows_no_decreases_clause)]
#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    btree_map_inv(old(floors)) && btree_set_wf(units) ==> {
        &&& btree_map_inv(final(floors))
        &&& never_lower(old(floors)@, final(floors)@)
        &&& forall|unit: Vec<u8>| #[trigger] units@.contains(unit) ==> closes(final(floors)@, unit@)
        &&& forall|p: [u8; 32]| (#[trigger] floor_of(final(floors)@, p)).first() == floor_of(old(floors)@, p).first()
            || closed_by(units@, p, floor_of(final(floors)@, p).first())
    },
))]
pub(super) fn close_named(floors: &mut BTreeMap<[u8; 32], GenerationFloor>, units: &BTreeSet<Vec<u8>>) {
    #[cfg(verus_keep_ghost)]
    proof! { byte_strings_are_ordered(); }
    let entries = units.iter();
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = entries.remaining();
        let ghost held = floors@;
        let ghost sound = btree_map_inv(&*floors) && btree_set_wf(units);
    }
    #[cfg(verus_keep_ghost)]
    proof! { if sound { units_meet(all, units@); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq() == all,
            sound ==> {
                &&& btree_map_inv(&*floors)
                &&& meets(all, units@)
                &&& never_lower(held, floors@)
                &&& forall|p: [u8; 32]| (#[trigger] floor_of(floors@, p)).first() == floor_of(held, p).first()
                    || closed_by(units@, p, floor_of(floors@, p).first())
                &&& forall|k: int| 0 <= k < iter.index@ ==> closes(floors@, (#[trigger] all[k])@)
            },
    ))]
    for unit in entries {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = floors@; }
        if let Some(named) = GenerationUnit::from_unit(unit.as_slice()) {
            let floor = GenerationFloor::after(named.generation);
            raise(floors, named.protection, floor);
            #[cfg(verus_keep_ghost)]
            proof! {
                if sound {
                    raising(before, named.protection, floor);
                    assert(units@.contains(*all[iter.index@ as int]));
                    assert forall|p: [u8; 32]| (#[trigger] floor_of(floors@, p)).first() == floor_of(held, p).first()
                        || closed_by(units@, p, floor_of(floors@, p).first()) by {
                        let _ = floor_of(before, p);
                        if p == named.protection && floor_of(before, p).first() < floor.first() {
                            assert(units@.contains(*unit) && names(unit@, named));
                        }
                    }
                    assert forall|again: GenerationUnit| #[trigger] names(unit@, again) implies
                        again.generation < floor_of(floors@, again.protection).first() by {
                        one_name(unit@, again, named);
                    }
                    assert forall|k: int| 0 <= k < iter.index@ implies closes(floors@, (#[trigger] all[k])@) by {
                        assert(closes(before, all[k]@));
                        assert forall|again: GenerationUnit| #[trigger] names(all[k]@, again) implies
                            again.generation < floor_of(floors@, again.protection).first() by {
                            assert(again.generation < floor_of(before, again.protection).first());
                        }
                    }
                }
            }
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        if sound {
            assert forall|unit: Vec<u8>| #[trigger] units@.contains(unit) implies closes(floors@, unit@) by {
                let k = choose|k: int| 0 <= k < all.len() && *(#[trigger] all[k]) == unit;
                assert(closes(floors@, all[k]@));
            }
        }
    }
}

/// What a publication says of `protection`: nothing without one, and `Some(None)` where it omits the protection.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> publication is None,
    publication matches Some(live) ==> btree_map_inv(live) ==>
        out == Some(if live@.contains_key(*protection) { Some(live@[*protection]) } else { None }),
))]
fn published(publication: Option<&BTreeMap<[u8; 32], u64>>, protection: &[u8; 32]) -> Option<Option<u64>> {
    #[cfg(verus_keep_ghost)]
    proof! { arrays_are_ordered::<32>(); }
    match publication {
        None => None,
        Some(live) => match live.get(protection) {
            Some(generation) => Some(Some(*generation)),
            None => Some(None),
        },
    }
}

/// Admits every generation that one of `units` names, over the floor that `predecessor` answers and the one held here. A
/// unit of another kind names none, and the first refused one ends the walk.
#[cfg_attr(verus_keep_ghost, verifier::exec_allows_no_decreases_clause)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|p: &[u8; 32]| #[trigger] predecessor.requires((p,)),
    ensures
        out is Ok && kept(floors, publication, units) ==> forall|unit: Vec<u8>, named: GenerationUnit|
            #[trigger] units@.contains(unit) && #[trigger] names(unit@, named) ==> admitted(floors@, predecessor, publication, named),
        out matches Err(refused) ==> {
            &&& refused.why matches Denied::Below(told) ==> refused.unit.generation < told.first()
            &&& kept(floors, publication, units) ==> {
                &&& exists|unit: Vec<u8>| #[trigger] units@.contains(unit) && names(unit@, refused.unit)
                &&& refused.why is Unproved ==> floor_of(floors@, refused.unit.protection).first() <= refused.unit.generation
            }
        },
))]
pub(super) fn admit<P: Fn(&[u8; 32]) -> GenerationFloor>(
    floors: &BTreeMap<[u8; 32], GenerationFloor>, predecessor: P, publication: Option<&BTreeMap<[u8; 32], u64>>,
    units: &BTreeSet<Vec<u8>>,
) -> Result<(), Refused> {
    #[cfg(verus_keep_ghost)]
    proof! { byte_strings_are_ordered(); }
    let entries = units.iter();
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost all = entries.remaining(); }
    #[cfg(verus_keep_ghost)]
    proof! { if btree_set_wf(units) { units_meet(all, units@); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq() == all,
            forall|p: &[u8; 32]| #[trigger] predecessor.requires((p,)),
            kept(floors, publication, units) ==> {
                &&& meets(all, units@)
                &&& forall|k: int, named: GenerationUnit| 0 <= k < iter.index@ && #[trigger] names(all[k]@, named)
                    ==> admitted(floors@, predecessor, publication, named)
            },
    ))]
    for unit in entries {
        if let Some(named) = GenerationUnit::from_unit(unit.as_slice()) {
            let answered = predecessor(&named.protection);
            let floor = answered.later(floor_at(floors, &named.protection));
            if let Err(why) = judge(named.generation, floor, published(publication, &named.protection)) {
                #[cfg(verus_keep_ghost)]
                proof! {
                    if kept(floors, publication, units) {
                        assert(units@.contains(*all[iter.index@ as int]));
                        assert(units@.contains(*unit) && names(unit@, named));
                    }
                }
                return Err(Refused { unit: named, why });
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                if kept(floors, publication, units) {
                    assert forall|again: GenerationUnit| #[trigger] names(unit@, again) implies
                        admitted(floors@, predecessor, publication, again) by {
                        one_name(unit@, again, named);
                        assert(predecessor.ensures((&again.protection,), answered));
                    }
                }
            }
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        if kept(floors, publication, units) {
            assert forall|unit: Vec<u8>, named: GenerationUnit| #[trigger] units@.contains(unit) && #[trigger] names(unit@, named)
                implies admitted(floors@, predecessor, publication, named) by {
                let k = choose|k: int| 0 <= k < all.len() && *(#[trigger] all[k]) == unit;
                assert(names(all[k]@, named));
            }
        }
    }
    Ok(())
}
