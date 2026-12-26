//! What a caller may be told of its own fork or restore from the records that its order left.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the receipt of an order says of a repeat of it.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ReceiptSays<O, D> {
    /// The key belongs to another request.
    Conflicts,
    Done(O),
    /// The order began, with the database that it planned.
    Begun(Option<D>),
    Absent,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn says<O, D>(receipt: Option<(bool, Option<O>, Option<D>)>) -> ReceiptSays<O, D> {
    match receipt {
        None => ReceiptSays::Absent,
        Some((same, outcome, planned)) => if !same {
            ReceiptSays::Conflicts
        } else {
            match outcome {
                Some(outcome) => ReceiptSays::Done(outcome),
                None => ReceiptSays::Begun(planned),
            }
        },
    }
}

pub(super) open spec fn unprepared(stated: bool, prepared: bool, accessed: bool) -> bool {
    !stated && !prepared && !accessed
}

}

/// Reads a receipt as whether it is of the same request, its outcome and the database that it planned.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == says(receipt),
        out is Absent <==> receipt is None,
))]
pub(super) fn receipt_says<O, D>(receipt: Option<(bool, Option<O>, Option<D>)>) -> ReceiptSays<O, D> {
    match receipt {
        None => ReceiptSays::Absent,
        Some((false, _, _)) => ReceiptSays::Conflicts,
        Some((true, Some(outcome), _)) => ReceiptSays::Done(outcome),
        Some((true, None, planned)) => ReceiptSays::Begun(planned),
    }
}

/// Whether a record is the one that a discard wrote before any preparation: it states no birth and reserves the same pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> unprepared(stated, prepared, accessed) && same_pool,
))]
pub(super) fn left_unborn(stated: bool, prepared: bool, accessed: bool, same_pool: bool) -> bool {
    !(stated || prepared || accessed) && same_pool
}

/// Whether a discard was of this very fork.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> parent && cut && filter && feed && reservation,
))]
pub(super) fn same_fork(parent: bool, cut: bool, filter: bool, feed: bool, reservation: bool) -> bool {
    parent && cut && filter && feed && reservation
}
