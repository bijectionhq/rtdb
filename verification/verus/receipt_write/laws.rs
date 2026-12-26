// A lifecycle receipt after it was created.
use crate::{receipt_write_step::{HeldReceipt, finishing, fork_stamp, repeating, reserved_child, reserving, same_fork_stamp},
    register::Ruling};
use vstd::prelude::*;

verus! {

/// One recorded fork admits at most one child and the retry key has exactly the reservation's time.
fn a_fork_cannot_be_retimed_or_redirected(word: u64, recorded: i64, child: u128, other: u128) {
    let stamp = fork_stamp(word);
    if let Some(decoded) = stamp {
        let matches_time = same_fork_stamp(decoded, recorded);
        assert(matches_time <==> word as int == recorded as int);
        assert(matches_time ==> recorded >= 0);
    }
    let same = reserved_child(Some(child), child);
    let different = reserved_child(Some(child), other);
    let missing = reserved_child(None, other);
    assert(same && !missing && (different ==> other == child));
}

/// RECEIPT-WRITE-1: nothing is written into a finished receipt.
fn a_finished_receipt_is_final(same_request: bool, reserved: bool, ordered_again: bool) {
    let outcome: Ruling<(), ()> = finishing(Some(HeldReceipt { same_request, finished: true, reserved, ordered_again }));
    let deadline: Ruling<(), ()> = reserving(Some(HeldReceipt { same_request, finished: true, reserved, ordered_again }));
    let mark: Ruling<(), ()> = repeating(Some(HeldReceipt { same_request, finished: true, reserved, ordered_again }));
    assert(!(outcome is Write) && !(deadline is Write) && !(mark is Write));
}

/// RECEIPT-WRITE-2: an order writes nothing into the receipt of another request that has the same key.
fn a_receipt_of_another_request_stays(finished: bool, reserved: bool, ordered_again: bool) {
    let outcome: Ruling<(), ()> = finishing(Some(HeldReceipt { same_request: false, finished, reserved, ordered_again }));
    let deadline: Ruling<(), ()> = reserving(Some(HeldReceipt { same_request: false, finished, reserved, ordered_again }));
    let mark: Ruling<(), ()> = repeating(Some(HeldReceipt { same_request: false, finished, reserved, ordered_again }));
    assert(!(outcome is Write) && !(deadline is Write) && !(mark is Write));
}

/// RECEIPT-WRITE-3: a repeated preparation finds the first deadline.
fn the_first_deadline_stays(same_request: bool, finished: bool, ordered_again: bool) {
    let out: Ruling<(), ()> = reserving(Some(HeldReceipt { same_request, finished, reserved: true, ordered_again }));
    assert(out is Keep);
}

}
