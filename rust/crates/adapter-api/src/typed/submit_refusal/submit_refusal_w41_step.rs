//! What the refusal of a retired basis on the wire has to name.
//!
//! `verification/verus/w41_c01_steps` mounts this file and `rust/crates/adapter-api` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The guard and the floor of a retired basis, if the refusal names both.
pub open spec fn retired(guard: Option<u32>, floor: Option<u64>) -> Option<(usize, u64)> {
    match (guard, floor) {
        (Some(guard), Some(floor)) => Some((guard as usize, floor)),
        _ => None,
    }
}

}

/// The guard whose basis retired and the floor that it met. A refusal that leaves out either judges no request.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == retired(guard, floor)))]
pub(super) fn retired_basis(guard: Option<u32>, floor: Option<u64>) -> Option<(usize, u64)> {
    match (guard, floor) {
        (Some(guard), Some(floor)) => Some((guard as usize, floor)),
        _ => None,
    }
}
