//! Which pool a grant names.
//!
//! `verification/verus/w29_c16_steps` mounts this file and `rust/crates/writer` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A grant without a pool holds in each pool. `same` says whether the pool that it names is the writer's.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (same == Some(false))))]
pub(super) fn names_other_pool(same: Option<bool>) -> bool {
    match same {
        Some(same) => !same,
        None => false,
    }
}
