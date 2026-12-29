//! Whether an owed erase pages now, and how an archive visit without a receipt ends.
//!
//! `verification/verus/w29_c16_steps` mounts this file and `rust/crates/erasure` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// `near` says whether the deadline is within the margin. A deadline that cannot be read pages.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (near != Some(false))))]
pub(super) fn pages(near: Option<bool>) -> bool {
    !matches!(near, Some(false))
}

/// How a visit that published no receipt ends.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Unreceipted {
    /// The disposal of the issuer gave the receipt up and stores that itself.
    Done,
    /// An audit has to pass first.
    AuditOwed,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures (out is Done) == given_up, (out is AuditOwed) == !given_up))]
pub(super) fn unreceipted(given_up: bool) -> Unreceipted {
    if given_up { Unreceipted::Done } else { Unreceipted::AuditOwed }
}
