//! When an elapsed keeper read can rejoin the shared wait.
//!
//! Mounted by `verification/verus/w42_a11_steps` and verified in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn has_time(remaining_ns: u128) -> bool { remaining_ns > 0 }

}

/// The clock reports zero remaining time both at and beyond the deadline.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> has_time(remaining_ns)))]
pub(super) fn rejoin(remaining_ns: u128) -> bool {
    remaining_ns != 0
}
