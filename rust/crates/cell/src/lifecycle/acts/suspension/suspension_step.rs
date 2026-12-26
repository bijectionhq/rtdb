//! What a Suspend finds in the suspension that stands, and what a Resume reads in a head and in its receipt.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the receipt of an order says of the outcome that its database shows.
pub(super) enum ReceiptTells {
    /// It holds this outcome.
    Confirmed,
    /// It holds none yet.
    Pending,
    /// It is of another request, or it holds another outcome.
    Unsettled,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The time through which receipts are forgotten. Where no watermark stands, only the least time is.
pub(crate) open spec fn forgotten_through(watermark: Option<i64>) -> i64 {
    match watermark { Some(through) => through, None => i64::MIN }
}

}

/// Whether a Suspend that names `epoch` is older than the suspension that stands under `held_epoch`: the epoch is retired, and
/// the suspension names a later one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (epoch <= retired_through && epoch < held_epoch),
))]
pub(super) fn is_outlived(epoch: u64, retired_through: u64, held_epoch: u64) -> bool {
    epoch <= retired_through && epoch < held_epoch
}

/// Whether a writer is seated at the head of `version`. `hot_at` is the version at which one was found.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> hot_at == Some(version)))]
pub(super) fn is_seated_at(hot_at: Option<u64>, version: u64) -> bool {
    match hot_at {
        Some(at) => at == version,
        None => false,
    }
}

/// Whether the receipt of an order issued at `issued` can be gone, so that its absence says nothing against the order.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> issued <= forgotten_through(watermark)))]
pub(super) fn is_forgotten(issued: i64, watermark: Option<i64>) -> bool {
    match watermark {
        Some(through) => issued <= through,
        None => issued == i64::MIN,
    }
}

/// What a receipt tells. `same_outcome` says of the outcome that it holds, if any, whether it is the one that is shown.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Confirmed <==> same_request && same_outcome == Some(true),
    out is Pending <==> same_request && same_outcome is None,
))]
pub(super) fn receipt_tells(same_request: bool, same_outcome: Option<bool>) -> ReceiptTells {
    if !same_request {
        return ReceiptTells::Unsettled;
    }
    match same_outcome {
        None => ReceiptTells::Pending,
        Some(same) => if same { ReceiptTells::Confirmed } else { ReceiptTells::Unsettled },
    }
}
