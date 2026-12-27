//! Whether an arm marks the claim that it meets.
//!
//! `verification/verus/w34_c07_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether an arm marks the claim on the item that it meets. `rearmed` says of a claim whether an earlier arm marked it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> rearmed == Some(false)))]
pub(super) fn marks_claim(rearmed: Option<bool>) -> bool {
    match rearmed {
        Some(marked) => !marked,
        None => false,
    }
}
