//! When an erase asks its keyrings for a closed floor before it sends the first swap.
//!
//! `verification/verus/w41_c01_steps` mounts this file and `rust/crates/erasure` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether the floors of all rings are read before the first send. With one ring nothing can land before its refusal, so its own
/// swap finds the floor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> rings == 0 || rings == 1))]
pub(super) fn probes_cohort(rings: usize) -> bool {
    rings > 1
}
