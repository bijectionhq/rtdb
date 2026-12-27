//! Which signed addresses a page of one owner passes over, and when it is full.
//!
//! `verification/verus/w40_c04_steps` mounts this file and `rust/crates/database` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `due` says that the reader has yet to get the receipt, and `reached` that the certified window goes so far.
pub(super) open spec fn told(due: bool, reached: bool) -> bool { due && reached }

/// A page takes no receipt above its limit.
pub(super) open spec fn full(held: usize, limit: usize) -> bool { held == limit }

}

/// Whether the page passes over a signed address without asking whose it is.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !told(due, reached)))]
pub(super) fn is_passed_over(due: bool, reached: bool) -> bool {
    !due || !reached
}

/// Whether the page ends before the next receipt.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> full(held, limit)))]
pub(super) fn is_full(held: usize, limit: usize) -> bool {
    held == limit
}
