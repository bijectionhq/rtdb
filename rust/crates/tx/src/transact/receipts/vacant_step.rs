//! Projection of a view-bound lookup for callers that only replay stored receipts.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The caller binds V to its invariant, view-specific vacancy token.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: anchored_request
pub enum Lookup<R, V> {
    Taken(R),
    Vacant(V),
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: anchored_request = RTDB.Writer.AnchoredReceipts.takenReceipt
pub open spec fn taken_receipt_spec<R, V>(slot: Lookup<R, V>) -> Option<R> {
    match slot {
        Lookup::Taken(value) => Some(value),
        Lookup::Vacant(_) => None,
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == taken_receipt_spec(slot),
))]
pub(crate) fn taken_receipt<R, V>(slot: Lookup<R, V>) -> Option<R> {
    match slot {
        Lookup::Taken(stored) => Some(stored),
        Lookup::Vacant(_) => None,
    }
}
