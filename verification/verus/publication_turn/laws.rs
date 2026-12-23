// The order of the publications that a flush cut held back (`rtdb_writer` `Waiting::release`).
use crate::publication_turn::{Purpose, lets_writes_in, turn_key};
use vstd::prelude::*;

verus! {

/// The order of the keys, as the sort of `Waiting::drain` compares them.
pub open spec fn first(a: (u8, i64, u64), b: (u8, i64, u64)) -> bool {
    a.0 < b.0 || (a.0 == b.0 && (a.1 < b.1 || (a.1 == b.1 && a.2 < b.2)))
}

/// An erasure goes before every other publication, however long that one waited.
pub fn an_erasure_goes_first(other: Purpose, due: i64, arrival: u64, other_arrival: u64)
    requires !(other is Erasure),
{
    let erasure = turn_key(Purpose::Erasure, due, arrival);
    let waited = turn_key(other, 0, other_arrival);
    assert(first(erasure, waited));
}

/// Of two erasures the one due earlier goes first, and the one that arrived earlier where both are due together.
pub fn the_erasure_due_earlier_goes_first(due: i64, later: i64, arrival: u64, other_arrival: u64)
    requires due < later || (due == later && arrival < other_arrival),
{
    let early = turn_key(Purpose::Erasure, due, arrival);
    let late = turn_key(Purpose::Erasure, later, other_arrival);
    assert(first(early, late));
}

/// After a publication that lets writes in every later one does, so one place for the catalog root parts them.
pub fn the_catalog_root_parts_the_turns(
    a: Purpose, a_due: i64, a_arrival: u64, b: Purpose, b_due: i64, b_arrival: u64,
) {
    let (one, other) = (turn_key(a, a_due, a_arrival), turn_key(b, b_due, b_arrival));
    let (one_lets, other_lets) = (lets_writes_in(a), lets_writes_in(b));
    assert(first(one, other) && one_lets ==> other_lets);
}

}
