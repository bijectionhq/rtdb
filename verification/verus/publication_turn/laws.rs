// The order of the publications that a flush cut held back (`rtdb_writer` `Waiting::release`).
use crate::publication_turn::{Purpose, TurnLine, key_before, lets_writes_in, turn_key};
use vstd::prelude::*;

verus! {

/// An erasure goes before every other publication, however long that one waited.
pub fn an_erasure_goes_first(other: Purpose, due: i64, arrival: u64, other_arrival: u64)
    requires !(other is Erasure),
{
    let erasure = turn_key(Purpose::Erasure, due, arrival);
    let waited = turn_key(other, 0, other_arrival);
    assert(key_before(erasure, waited));
}

/// Of two erasures the one due earlier goes first, and the one that arrived earlier where both are due together.
pub fn the_erasure_due_earlier_goes_first(due: i64, later: i64, arrival: u64, other_arrival: u64)
    requires due < later || (due == later && arrival < other_arrival),
{
    let early = turn_key(Purpose::Erasure, due, arrival);
    let late = turn_key(Purpose::Erasure, later, other_arrival);
    assert(key_before(early, late));
}

/// After a publication that lets writes in every later one does, so one place for the catalog root parts them.
pub fn the_catalog_root_parts_the_turns(
    a: Purpose, a_due: i64, a_arrival: u64, b: Purpose, b_due: i64, b_arrival: u64,
) {
    let (one, other) = (turn_key(a, a_due, a_arrival), turn_key(b, b_due, b_arrival));
    let (one_lets, other_lets) = (lets_writes_in(a), lets_writes_in(b));
    assert(key_before(one, other) && one_lets ==> other_lets);
}

/// An erasure that is let in stands before the catalog root, however many publications wait.
fn a_waiting_erasure_stands_before_the_root<T>(line: &mut TurnLine<T>, deadline: i64, capacity: usize, held: T)
    requires old(line).ordered(),
{
    let let_in = line.offer(Purpose::Erasure, deadline, capacity, held).is_ok();
    let before_root = line.erasures();
    assert(let_in ==> before_root > 0);
}

}
