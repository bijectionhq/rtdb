// A lifecycle receipt after it was created.
use crate::{receipt_write_step::{HeldReceipt, finishing, reserving}, register::Ruling};
use vstd::prelude::*;

verus! {

/// RECEIPT-WRITE-1: nothing is written into a finished receipt.
fn a_finished_receipt_is_final(same_request: bool, reserved: bool) {
    let outcome: Ruling<(), ()> = finishing(Some(HeldReceipt { same_request, finished: true, reserved }));
    let deadline: Ruling<(), ()> = reserving(Some(HeldReceipt { same_request, finished: true, reserved }));
    assert(!(outcome is Write) && !(deadline is Write));
}

/// RECEIPT-WRITE-2: an order writes nothing into the receipt of another request that has the same key.
fn a_receipt_of_another_request_stays(finished: bool, reserved: bool) {
    let outcome: Ruling<(), ()> = finishing(Some(HeldReceipt { same_request: false, finished, reserved }));
    let deadline: Ruling<(), ()> = reserving(Some(HeldReceipt { same_request: false, finished, reserved }));
    assert(!(outcome is Write) && !(deadline is Write));
}

/// RECEIPT-WRITE-3: a repeated preparation finds the first deadline.
fn the_first_deadline_stays(same_request: bool, finished: bool) {
    let out: Ruling<(), ()> = reserving(Some(HeldReceipt { same_request, finished, reserved: true }));
    assert(out is Keep);
}

}
