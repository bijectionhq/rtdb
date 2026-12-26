//! What may still be written into a lifecycle receipt that stands: its fork deadline once, the mark that it was
//! ordered again once, and its outcome once.
//! Verus area `receipt_write`.

#![allow(unexpected_cfgs)]

use rtdb_store::register::Ruling;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The receipt under the key of an order, compared with that order.
pub(super) struct HeldReceipt {
    pub(super) same_request: bool,
    pub(super) finished: bool,
    pub(super) reserved: bool,
    pub(super) ordered_again: bool,
}

/// A fork stamp is an unsigned big-endian word in the nonnegative half of signed Unix milliseconds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> word as int <= i64::MAX as int,
    out matches Some(millis) ==> millis as int == word as int,
))]
pub(super) fn fork_stamp(word: u64) -> Option<i64> {
    if word > i64::MAX as u64 { None } else { Some(word as i64) }
}

/// A reservation cannot extend the retry window by changing its separately recorded time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (decoded == recorded)))]
// lean-link: receipt_write = RTDB.Cell.ReceiptRace.sameExpiry
pub(super) fn same_fork_stamp(decoded: i64, recorded: i64) -> bool {
    decoded == recorded
}

/// Only a fork outcome supplies a child, and that outcome admits exactly its own child.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (recorded == Some(requested))))]
// lean-link: receipt_write = RTDB.Cell.ReceiptRace.grantsFork
pub(super) fn reserved_child(recorded: Option<u128>, requested: u128) -> bool {
    match recorded {
        Some(child) => child == requested,
        None => false,
    }
}

/// Finishing and withdrawing an order both need its own still unfinished receipt.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (same_request && !finished)))]
// lean-link: receipt_write = RTDB.Cell.ReceiptRace.unfinishedOf
pub(super) fn unfinished_of(same_request: bool, finished: bool) -> bool {
    same_request && !finished
}

/// Records the outcome on the unfinished receipt of the same request. Every other receipt stays, and its reader learns
/// from it what stands.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Write <==> (held matches Some(receipt) && receipt.same_request && !receipt.finished),
    !(out is Refuse),
))]
pub(super) fn finishing<R>(held: Option<HeldReceipt>) -> Ruling<(), R> {
    match held {
        Some(receipt) => if unfinished_of(receipt.same_request, receipt.finished) { Ruling::Write(()) } else { Ruling::Keep },
        None => Ruling::Keep,
    }
}

/// Records the deadline of a fork on the unfinished receipt of the same request that has none. The first deadline stays.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Write <==> (held matches Some(receipt) && receipt.same_request && !receipt.finished && !receipt.reserved),
    !(out is Refuse),
))]
pub(super) fn reserving<R>(held: Option<HeldReceipt>) -> Ruling<(), R> {
    match held {
        Some(HeldReceipt { same_request: true, finished: false, reserved: false, .. }) => Ruling::Write(()),
        None | Some(_) => Ruling::Keep,
    }
}

/// Marks the unfinished receipt of the same request before another attempt under its key acts, so that the attempt that
/// created the receipt does not speak for this one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Write <==> (held matches Some(receipt) && receipt.same_request && !receipt.finished && !receipt.ordered_again),
    !(out is Refuse),
))]
pub(super) fn repeating<R>(held: Option<HeldReceipt>) -> Ruling<(), R> {
    match held {
        Some(HeldReceipt { same_request: true, finished: false, ordered_again: false, .. }) => Ruling::Write(()),
        None | Some(_) => Ruling::Keep,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn finish_and_cleanup_require_the_same_unanswered_request() {
        assert!(matches!(finishing::<()>(None), Ruling::Keep));
        for (same_request, finished, eligible) in [
            (true, false, true), (true, true, false), (false, false, false), (false, true, false),
        ] {
            let held = HeldReceipt { same_request, finished, reserved: true, ordered_again: true };
            assert_eq!(unfinished_of(same_request, finished), eligible);
            assert_eq!(matches!(finishing::<()>(Some(held)), Ruling::Write(())), eligible);
        }
    }
}
