// The address that a record states for a deleted or erased row (`Effect::DeletePlaced`, `Effect::EraseIid`).
// `TransactionBuffer::stated_iid` takes it only where `addresses` holds for the row's own id.
use crate::placed::{addresses, at};
use vstd::prelude::*;

verus! {

/// The address that a row was put at is accepted, with or without its place known.
fn the_address_of_a_put_is_accepted(place: [u8; 4], home: [u8; 16]) {
    let put = at(place, &home);
    assert(put@.subrange(0, 4) =~= place@);
    assert(put@.subrange(4, 16) =~= home@.subrange(0, 12));
    let known = addresses(Some(place), &home, &put);
    let unknown = addresses(None, &home, &put);
    assert(known && unknown);
}

/// An address of one row is refused for a row with other bytes, wherever it is said to lie.
fn no_address_serves_two_rows(place: [u8; 4], known: Option<[u8; 4]>, home: [u8; 16], other: [u8; 16])
    requires home@.subrange(0, 12) != other@.subrange(0, 12),
{
    let put = at(place, &home);
    assert(put@.subrange(4, 16) =~= home@.subrange(0, 12));
    let accepted = addresses(known, &other, &put);
    assert(!accepted);
}

/// An address at another place is refused where the row's place is known.
fn a_known_place_is_the_only_one(place: [u8; 4], other: [u8; 4], home: [u8; 16])
    requires place@ != other@,
{
    let put = at(other, &home);
    assert(put@.subrange(0, 4) =~= other@);
    let accepted = addresses(Some(place), &home, &put);
    assert(!accepted);
}

}
