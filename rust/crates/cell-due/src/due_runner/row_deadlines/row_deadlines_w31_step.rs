//! When a pool is asked to arm something.
//!
//! `verification/verus/w31_c10_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether there is something to arm. A call without a due names no database, so it is not made.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> dues == 0))]
pub(super) fn owes_arming(dues: usize) -> bool {
    dues > 0
}
