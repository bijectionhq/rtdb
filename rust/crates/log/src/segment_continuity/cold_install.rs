//! Whether an installed segment is the one that a wake of a Cold head planned.
//!
//! `verification/verus/cold_install` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The positions of a genesis that a Cold wake fixes before it asks for the seal.
#[derive(Clone, Copy)]
pub(super) struct Bounds {
    pub base: u64,
    pub last_allowed: u64,
    pub masking: u64,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (installed == planned && same_predecessor)))]
pub(super) fn same_plan(installed: Bounds, planned: Bounds, same_predecessor: bool) -> bool {
    installed.base == planned.base
        && installed.last_allowed == planned.last_allowed
        && installed.masking == planned.masking
        && same_predecessor
}
