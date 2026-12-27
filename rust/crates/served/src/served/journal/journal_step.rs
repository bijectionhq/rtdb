//! How many records of the served log one page takes.
//!
//! `verification/verus/w37_c08_steps` mounts this file and `rust/crates/log` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The records of a page of at most `most` where `left` are still to be read.
pub(super) open spec fn page_of(most: usize, left: usize) -> usize {
    if most <= left { most } else { left }
}

}

/// Never past the records that are left: those behind them are of the next generation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == page_of(most, left)))]
pub(super) fn rows_taken(most: usize, left: usize) -> usize {
    if most <= left { most } else { left }
}
