//! The length that is hashed before a label.
//!
//! `verification/verus/w41_c05_steps` mounts this file and `rust/crates/storage-encoding` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The whole length of a label. Labels of different lengths are hashed with different lengths, so no salt and label can be
/// read as another pair.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == len as int))]
pub(super) fn hashed_length(len: usize) -> u64 {
    len as u64
}
