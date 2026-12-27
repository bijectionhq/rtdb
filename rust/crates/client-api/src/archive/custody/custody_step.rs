//! Which refusals of an inventory leave a copy between two states.
//!
//! `verification/verus/w39_c03_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a refusal says that something of a copy is left to remove. `required` is the refusal that asks for it, and `unknown`
/// the one after a publication that may have happened.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!required && !unknown)))]
pub(super) fn owes_cleanup(required: bool, unknown: bool) -> bool {
    required || unknown
}
