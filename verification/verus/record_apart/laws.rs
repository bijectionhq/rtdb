// What one damaged record does to a pass over many.
use crate::step::{Apart, Indexed, StartRuling, indexed, start_over, told_apart};
use vstd::prelude::*;

verus! {

/// RECORD-APART-1: a record that is absent, one that the store did not give and one that does not decode are told apart.
fn three_answers(error: u8, other: u8) {
    let absent = told_apart::<u8, u8>(Ok(None), false);
    let damaged = told_apart::<u8, u8>(Err(error), true);
    let unread = told_apart::<u8, u8>(Err(other), false);
    assert(absent matches Ok(Apart::Absent));
    assert(damaged matches Ok(Apart::Damaged(_)));
    assert(unread is Err);
}

/// RECORD-APART-2: a damaged receipt never stops the start of a node, and it is told.
fn a_damaged_receipt_starts_the_node(error: u8) {
    let ruling = start_over::<u8>(Apart::Damaged(error));
    assert(ruling == StartRuling::Tell(error));
}

/// RECORD-APART-3: a database whose route does not decode is never told as one that is not in the pool.
fn a_damaged_route_is_not_elsewhere(error: u8) {
    let said = indexed::<u8, u8>(Apart::Damaged(error));
    assert(said == Indexed::<u8, u8>::Unknown(error));
}

}
