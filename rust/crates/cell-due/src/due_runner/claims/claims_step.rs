//! Whether a node takes one more claim. `verification/verus/w23_c07_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a claim that was just counted may be written. `closed`: the node drains.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !closed))]
pub(super) fn may_claim(closed: bool) -> bool {
    !closed
}
