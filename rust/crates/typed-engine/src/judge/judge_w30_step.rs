//! Allowed lengths of erasure scope keys.
//!
//! `verification/verus/w30_c08_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether an erasure unit has a length that no row can carry.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !(0 < bytes <= most)))]
pub(super) fn misses_unit_length(bytes: usize, most: usize) -> bool {
    bytes == 0 || bytes > most
}
