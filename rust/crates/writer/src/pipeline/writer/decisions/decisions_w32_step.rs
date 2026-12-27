//! Which orders a write basis leaves out.
//!
//! `verification/verus/w32_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether an order names a speculative basis for a request that writes nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!names_basis || !validates)))]
pub(super) fn lacks_write(names_basis: bool, validates: bool) -> bool {
    names_basis && validates
}
