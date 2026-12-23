//! What a budget that went beyond its parent gives back.
//!
//! `verification/verus/byte_budget` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Of `bytes` released by an overdraft that holds `beyond` bytes its parent had no room for, those that end the excess. The
/// parent gets back the others. The excess ends first, so the parent never gets back more than it gave.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= bytes, out <= beyond,
        out < bytes ==> out == beyond,
))]
pub(super) fn repaid(beyond: usize, bytes: usize) -> usize {
    if bytes < beyond { bytes } else { beyond }
}
