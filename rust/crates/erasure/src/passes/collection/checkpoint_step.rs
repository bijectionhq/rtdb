//! Which checkpoint a root object may carry.
//!
//! `verification/verus/w19_c03_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a checkpoint is the one that a root object stands for: it is of the `same` database, `names` the root that the
/// object carries, and goes `through` the position in the name of the object.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> same && names && named == Some(through),
))]
pub(super) fn stands_for(same: bool, names: bool, named: Option<u64>, through: u64) -> bool {
    match named {
        Some(at) => same && names && at == through,
        None => false,
    }
}
