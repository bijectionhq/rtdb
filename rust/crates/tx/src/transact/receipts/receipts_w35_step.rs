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
