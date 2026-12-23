use crate::coord::Cut;
use crate::head_source::Source;
use crate::read_selector::{ReadPoint, ReadSelector};
use vstd::prelude::*;

verus! {

// LAW: a head at the basis that a selector requires covers both the floor of the reader and the cut that it names.
pub fn a_required_basis_covers_the_floor_and_the_cut(selector: ReadSelector, floor: Cut) {
    let selector = selector.with_floor(Some(floor));
    let required = selector.required_basis();
    let exact = selector.exact_basis();
    assert(required is Some);
    assert(floor.version.0 <= required->0.version.0);
    assert(exact matches Some(exact) ==> exact.version.0 <= required->0.version.0);
}

// LAW: a handle that reads its own seat follows no other.
pub fn a_seat_follows_nobody(source: &Source) {
    let seat = source.is_seat();
    let follows = source.follows();
    let followed = source.followed();
    assert(!(seat && follows));
    assert(follows == (followed is Some));
}

}
