//! Which ids a failover certificate can name.
//!
//! `verification/verus/w40_c06_steps` mounts this file and `rust/crates/adapter-api` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a number is the id of something. The nil id names nothing, so no certificate says what became of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> id > 0))]
pub(super) fn is_named(id: u128) -> bool {
    id != 0
}
