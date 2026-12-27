//! Whether the entries of a census declaration hold an erase.
//!
//! `verification/verus/w34_c09_steps` mounts this file and `rust/crates/erasure` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether an erase waits for the operator: any of the `named` entries still tells of an erased row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> named == 0))]
pub(super) fn holds_names(named: usize) -> bool {
    named > 0
}
