//! How often a recorded batch may write one row of the bindings.
//!
//! `verification/verus/w41_c09_steps` mounts this file and `rust/crates/tx` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a write of a binding or of an attachment stands: it `fits` what the batch asked for, and no earlier write of the
/// record took its row (`again`).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!fits || again)))]
pub(super) fn stands_once(fits: bool, again: bool) -> bool {
    fits && !again
}
