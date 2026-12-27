//! What the image of a suspension register states before any order was given.
//!
//! `verification/verus/w34_c06_steps` mounts this file and `rust/crates/typed-engine` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The epoch of a first writer, and whether its register is suspended.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.0 == 1, !out.1))]
pub(super) fn opening() -> (u64, bool) {
    (1, false)
}

/// The receipt in the image of a register that keeps none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == [0u8; 32usize]))]
pub(super) fn no_receipt() -> [u8; 32] {
    [0; 32]
}
