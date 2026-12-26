//! Which logs a Move may join, and which held writer it may fence.
//!
//! `verification/verus/w29_c11_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn joins(same_database: bool, same_pool: bool) -> bool {
    same_database && !same_pool
}

pub(crate) open spec fn stands(same_epoch: bool, authorized: Option<bool>, named: bool) -> bool {
    same_epoch && authorized == Some(true) && named
}
}

/// A Move goes from one pool to another and carries one database.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == joins(same_database, same_pool),
))]
pub(super) fn moves_between(same_database: bool, same_pool: bool) -> bool {
    same_database && !same_pool
}

/// The seat, the head's segment and the head's tenure all have to be those that the Move was decided on. `authorized` is
/// `None` for a head without a segment.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == stands(same_epoch, authorized, named),
))]
pub(super) fn tenure_stands(same_epoch: bool, authorized: Option<bool>, named: bool) -> bool {
    match authorized {
        Some(held) => same_epoch && held && named,
        None => false,
    }
}
