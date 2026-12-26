use std::collections::{BTreeMap, BTreeSet};

use crate::{
    checkpoint,
    floor::{Denied, GenerationFloor, floor_at, floor_of, judge},
    held::{admit, any_rises, close_named, join, raise, rises},
    unit_digest::{GenerationUnit, names, one_name},
};
use vstd::{prelude::*, std_specs::btree::*};

verus! {

/// M59. A checkpoint preserves every raised floor, including exhaustion.
fn raised_floors_reopen(floor: GenerationFloor)
    requires floor.first() > 0,
{
    let field = checkpoint::write(floor);
    let reopened = checkpoint::read(field);
    assert(reopened == Some(floor));
}

/// Every readable minimum has a unique representation.
fn accepted_minima_are_canonical(field: Option<u64>) {
    match checkpoint::read(field) {
        Some(floor) => {
            let encoded = checkpoint::write(floor);
            assert(encoded == field);
            assert(floor.first() > 0);
        }
        None => assert(field == Some(0u64)),
    }
}

/// Even a new publication cannot reopen a generation closed before the checkpoint.
fn reopened_purge_refuses_publication(purged: u64, named: u64, inherited: GenerationFloor)
    requires named <= purged,
{
    let floor = GenerationFloor::after(purged).later(inherited);
    let field = checkpoint::write(floor);
    let reopened = checkpoint::read(field);
    assert(reopened == Some(floor));
    if let Some(held) = reopened {
        let judged = judge(named, held, Some(Some(named)));
        assert(judged == Err::<(), Denied>(Denied::Below(floor)));
    }
}

// LAW: a purged generation is never written again, whatever is joined to the floor and whatever a publication says.
fn a_purged_generation_never_returns(
    purged: u64, named: u64, held: GenerationFloor, joined: GenerationFloor, published: Option<Option<u64>>,
)
    requires named <= purged,
{
    let floor = held.including_purge(Some(purged)).later(joined);
    let judged = judge(named, floor, published);
    assert(judged is Err);
    assert(judged->Err_0 is Below);
}

// LAW: the family learns of an arm's purge just the generation that it closed.
fn the_family_closes_what_the_arm_purged(purged: u64) {
    let closed = GenerationFloor::after(purged).closed();
    assert(closed == Some(purged));
}

// LAW: a floor that is stored never falls, and one that would not rise is not stored.
fn a_stored_floor_only_rises(held: GenerationFloor, minimum: GenerationFloor) {
    match held.raised_to(minimum) {
        Some(raised) => {
            let joined = held.later(minimum);
            assert(held.first() < raised.first() && raised.first() == joined.first());
        }
        None => {
            let joined = held.later(minimum);
            assert(joined.first() == held.first());
        }
    }
}

// LAW: a writer without a live publication is told to try again only where its generation may still be open.
fn an_unproved_write_may_still_be_open(named: u64, floor: GenerationFloor) {
    let judged = judge(named, floor, None);
    assert(judged == Err::<(), Denied>(Denied::Unproved) <==> floor.first() <= named);
}

// LAW: the arm that purges a generation writes no unit that names it or an earlier one, whatever its predecessor answers
// and whatever a publication says.
fn an_arm_never_writes_what_it_purges<P: Fn(&[u8; 32]) -> GenerationFloor>(
    floors: &mut BTreeMap<[u8; 32], GenerationFloor>, purged: &BTreeSet<Vec<u8>>, predecessor: P,
    publication: Option<&BTreeMap<[u8; 32], u64>>, units: &BTreeSet<Vec<u8>>,
    Ghost(closed): Ghost<(Vec<u8>, GenerationUnit)>, Ghost(again): Ghost<(Vec<u8>, GenerationUnit)>,
)
    requires
        btree_map_inv(old(floors)), btree_set_wf(purged), btree_set_wf(units),
        publication matches Some(live) ==> btree_map_inv(live),
        forall|p: &[u8; 32]| #[trigger] predecessor.requires((p,)),
        purged@.contains(closed.0), names(closed.0@, closed.1),
        units@.contains(again.0), names(again.0@, again.1),
        again.1.protection == closed.1.protection, again.1.generation <= closed.1.generation,
{
    close_named(floors, purged);
    assert(closed.1.generation < floor_of(floors@, closed.1.protection).first());
    let judged = admit(floors, predecessor, publication, units);
    assert(judged is Err);
}

// LAW: once the owner's floors have taken an arm's floors, no later write names a generation that the arm closed.
fn a_joined_floor_refuses_every_later_write(
    stored: &mut BTreeMap<[u8; 32], GenerationFloor>, arm: &BTreeMap<[u8; 32], GenerationFloor>,
    publication: Option<&BTreeMap<[u8; 32], u64>>, units: &BTreeSet<Vec<u8>>, Ghost(again): Ghost<(Vec<u8>, GenerationUnit)>,
)
    requires
        btree_map_inv(old(stored)), btree_map_inv(arm), btree_set_wf(units),
        publication matches Some(live) ==> btree_map_inv(live),
        units@.contains(again.0), names(again.0@, again.1),
        again.1.generation < floor_of(arm@, again.1.protection).first(),
{
    join(stored, arm);
    assert(again.1.generation < floor_of(stored@, again.1.protection).first());
    let own: BTreeMap<[u8; 32], GenerationFloor> = BTreeMap::new();
    let judged = admit(stored, |p: &[u8; 32]| -> (out: GenerationFloor) { GenerationFloor::AtLeast(0) }, publication, units);
    assert(judged is Err);
    let held: &BTreeMap<[u8; 32], GenerationFloor> = stored;
    let answer = |p: &[u8; 32]| -> (out: GenerationFloor)
        ensures btree_map_inv(held) ==> out == floor_of(held@, *p),
    {
        floor_at(held, p)
    };
    let judged = admit(&own, answer, publication, units);
    assert(judged is Err);
}

// LAW: the shell skips a step only where the step changes no floor.
fn a_skipped_step_changes_no_floor(
    floors: &mut BTreeMap<[u8; 32], GenerationFloor>, others: &BTreeMap<[u8; 32], GenerationFloor>, protection: [u8; 32],
    minimum: GenerationFloor,
)
    requires btree_map_inv(old(floors)), btree_map_inv(others),
{
    if !rises(floors, &protection, minimum) {
        raise(floors, protection, minimum);
        assert(floors@ == old(floors)@);
        if !any_rises(floors, others) {
            join(floors, others);
            assert forall|p: [u8; 32]| (#[trigger] floor_of(floors@, p)).first() == floor_of(old(floors)@, p).first() by {
                assert(!(floor_of(old(floors)@, p).first() < floor_of(others@, p).first()));
            }
        }
    }
}

// LAW: the unit of a generation reads back as that generation.
fn a_named_generation_reads_back(generation: GenerationUnit) {
    let unit = generation.to_unit();
    let read = GenerationUnit::from_unit(unit.as_slice());
    assert(read is Some) by { assert(names(unit@, generation)); }
    proof { one_name(unit@, generation, read->Some_0); }
    assert(read->Some_0.protection == generation.protection && read->Some_0.generation == generation.generation);
}

}
