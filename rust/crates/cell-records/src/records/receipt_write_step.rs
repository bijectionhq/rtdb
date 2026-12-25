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

/// Records the outcome on the unfinished receipt of the same request. Every other receipt stays, and its reader learns
/// from it what stands.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Write <==> (held matches Some(receipt) && receipt.same_request && !receipt.finished),
    !(out is Refuse),
))]
pub(super) fn finishing<R>(held: Option<HeldReceipt>) -> Ruling<(), R> {
    match held {
        Some(HeldReceipt { same_request: true, finished: false, .. }) => Ruling::Write(()),
        None | Some(_) => Ruling::Keep,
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
