// How a write keys a row of a placed table (Lean `RTDB.Writer.PlacedKeys`).
use crate::placing::{addressed, keyed, locality, Addressed, Keyed, Locality, PlacedBy};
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

}
