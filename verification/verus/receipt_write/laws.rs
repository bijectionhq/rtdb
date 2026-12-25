// A lifecycle receipt after it was created.
use crate::{receipt_write_step::{HeldReceipt, finishing, repeating, reserving}, register::Ruling};
use vstd::prelude::*;

verus! {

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
