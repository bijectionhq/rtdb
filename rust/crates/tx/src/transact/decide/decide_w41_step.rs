//! When a declaration has changed since the cut of a claim.
//!
//! `verification/verus/w41_c10_steps` mounts this file and `rust/crates/tx` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a declaration changed after the cut that a claim was judged at. `covered` says whether the cut covers the newest change
/// of it, and is `None` where the head knows of none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> covered == Some(false)))]
pub(super) fn is_changed(covered: Option<bool>) -> bool {
    match covered {
        Some(stands) => !stands,
        None => false,
    }
}
