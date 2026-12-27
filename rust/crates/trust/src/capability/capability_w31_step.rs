//! When the ceiling of one root lies within that of another.
//!
//! `verification/verus/w31_c10_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a ceiling contains a narrower one. It does so in its pools, in its coverage and in its rights, never in some of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!pools || !coverage || !rights)))]
pub(super) fn contains_ceiling(pools: bool, coverage: bool, rights: bool) -> bool {
    pools && coverage && rights
}
