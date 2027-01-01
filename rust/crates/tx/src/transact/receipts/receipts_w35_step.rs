//! Which units a receipt is attached to.
//!
//! `verification/verus/w35_c01_steps` mounts this file and `rust/crates/tx` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// Whether a unit of a put is on the receipt once its record is bound.
pub open spec fn attached(of_receipts: bool, closed: bool) -> bool { !of_receipts && !closed }
}

/// What decides whether the receipt of an erase is only an acknowledgement.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Acknowledgement {
    /// The writer ordered the erase itself, so its receipt tells nothing of a row.
    Only,
    /// A premise can tell of an erased row.
    Withheld,
    /// The kept submission and its evidence decide.
    Submission,
}

/// The writer's own order comes before the premises of a submission.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Only) <==> ordered,
    (out is Withheld) <==> (!ordered && premises),
    (out is Submission) <==> (!ordered && !premises),
))]
pub(crate) fn acknowledgement(ordered: bool, premises: bool) -> Acknowledgement {
    if ordered { return Acknowledgement::Only; }
    if premises { Acknowledgement::Withheld } else { Acknowledgement::Submission }
}

/// Whether a put gives its units to the receipt of its transaction. The receipt's own row is no row of the transaction.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> attached(of_receipts, false)))]
pub(crate) fn attaches_put(of_receipts: bool) -> bool {
    !of_receipts
}

/// Whether the receipt of an erase stays attached to a unit. Attached to one that the erase itself `closed`, it would redact
/// its own body.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> attached(false, closed)))]
pub(crate) fn keeps_unit(closed: bool) -> bool {
    !closed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !present,
))]
pub(super) fn needs_unit(present: bool) -> bool {
    !present
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if first_invalid is None { count } else { 0 }),
))]
pub(super) fn attachable_units(count: usize, first_invalid: Option<usize>) -> usize {
    match first_invalid {
        Some(_) => 0,
        None => count,
    }
}
