// An embedded member resolves the erases it owes before it decides a write (RTDB `Erase.SliceRefund`).
use crate::erase_turn::{EraseTurn, erase_turn};
use vstd::prelude::*;

verus! {

/// ERASE-TURN-1: a member that owes an erase never decides a write at once.
fn a_write_never_passes_an_owed_erase(owed: i64, head: Option<i64>, write: i64) {
    let turn = erase_turn(Some(owed), head, write);
    assert(!(turn is Settled));
}

/// ERASE-TURN-2: a resolution takes a cut of its own, after the erase it resolves and the member's head and before the write.
fn a_resolution_stands_between_the_head_and_the_write(owed: i64, head: i64, write: i64) {
    let turn = erase_turn(Some(owed), Some(head), write);
    if let EraseTurn::At(at) = turn {
        assert(owed <= at && head < at && at < write);
    }
}

/// ERASE-TURN-3: a member that owes nothing decides every write.
fn a_settled_member_decides(head: Option<i64>, write: i64) {
    let turn = erase_turn(None, head, write);
    assert(turn is Settled);
}

}
