// What one damaged record does to a pass over many.
use crate::step::{Apart, Indexed, StartRuling, Undecoded, decode_failure, indexed, start_over, told_apart};
use crate::feed_step::{Lookup, Refusal, lookup, refusal};
use vstd::prelude::*;

verus! {

fn a_denial_never_supplies_a_key(id: u128, detail: u64, unknown: bool, busy: bool) {
    let why = refusal(Some(detail), unknown, busy);
    let key = lookup::<u64, u128, Refusal<u64>>(Err(why), id);
    assert(key == Lookup::<u64, u128, Refusal<u64>>::Refused(Refusal::Denied(detail)));
}

/// RECORD-APART-1: a record that is absent, one that the store did not give and one that does not decode are told apart.
fn three_answers(error: u8, other: u8) {
    let absent = told_apart::<u8, u8>(Ok(None), None);
    let codec = decode_failure(true, false);
    let damaged = told_apart::<u8, u8>(Err(error), codec);
    let store = decode_failure(false, false);
    let unread = told_apart::<u8, u8>(Err(other), store);
    assert(absent matches Ok(Apart::Absent));
    assert(damaged matches Ok(Apart::Damaged((Undecoded::Damaged, e))) && e == error);
    assert(unread matches Err(e) && e == other);
}

fn another_format_remains_unknown(error: u8) {
    let format = decode_failure(false, true);
    let read = told_apart::<Option<u8>, u8>(Err(error), format);
    match read {
        Ok(route) => {
            let said = indexed(route);
            assert(said == Indexed::<u8, (Undecoded, u8)>::Unknown((Undecoded::OtherFormat, error)));
        }
        Err(_) => { assert(false); }
    }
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
