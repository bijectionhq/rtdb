// How a write keys a row of a placed table (Lean `RTDB.Writer.PlacedKeys`).
use crate::placing::{addressed, keyed, locality, Addressed, Keyed, Locality, PlacedBy};
use crate::{place::Place, placement_class::{PlacementClass, placed_under}};
use vstd::prelude::*;

verus! {

/// A write that the decision does not refuse and that holds a usable value names the row's place.
pub fn a_keyed_row_has_a_place(by: PlacedBy, id: u64, held: Option<u64>)
    requires by is Column ==> held is Some,
{
    let noted = keyed(by, held.is_some());
    let at = locality(by, id, held);
    assert(!(noted is Refused));
    assert(!(at is Missing));
    assert(noted is Nothing <==> at is Home);
}

/// A write by `_id` alone to a table that another column places is refused, and staging could not place it either.
pub fn an_id_alone_does_not_place_a_row(id: u64) {
    let noted = keyed(PlacedBy::Column, false);
    let at = locality(PlacedBy::Column, id, None);
    assert(noted is Refused);
    assert(at is Missing);
}

/// The value that a write holds in another column never moves a row that its `_id` places.
pub fn an_id_placed_row_ignores_other_values(id: u64, held: Option<u64>) {
    let at = locality(PlacedBy::Id, id, held);
    assert(at == Locality::At(id));
}

/// The place that a delete names is where it goes, whatever an earlier write keyed.
pub fn a_named_place_wins(named: u64, noted: Option<u64>) {
    let at = addressed(PlacedBy::Column, Some(named), noted);
    assert(at == Addressed::At(named));
}

/// A delete missing the placement column can still use the iid noted by an earlier write.
pub fn a_missing_place_uses_the_noted_iid(id: u64, iid: u64) {
    let decision = (
        locality(PlacedBy::Column, id, None),
        addressed(PlacedBy::Column, None, Some(iid)),
    );
    let borrowed = &decision;
    let (place, delete) = *borrowed;
    assert(place is Missing);
    assert(delete == Addressed::At(iid));
}

/// Two tables whose places are taken under one name put one locality value at one place, whichever columns place them.
/// `one` and `other` are the derivation of a lineage at that value.
pub fn tables_under_one_name_share_a_place<F: FnOnce(&str) -> [u8; 4], G: FnOnce(&str) -> [u8; 4]>(
    left: &PlacementClass, right: &PlacementClass, one: F, other: G, Ghost(derived): Ghost<spec_fn(Seq<char>) -> [u8; 4]>,
) -> (out: (Place, Place))
    requires
        placed_under(*left) == placed_under(*right),
        forall|name: &str| call_requires(one, (name,)),
        forall|name: &str| call_requires(other, (name,)),
        forall|name: &str, bytes: [u8; 4]| #[trigger] call_ensures(one, (name,), bytes) ==> bytes == derived(name@),
        forall|name: &str, bytes: [u8; 4]| #[trigger] call_ensures(other, (name,), bytes) ==> bytes == derived(name@),
    ensures out.0 == out.1, out.0 is Home == (placed_under(*left) is None),
{
    (left.place(one), right.place(other))
}

}
