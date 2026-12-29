//! What a node that leaves its pool does with due items. `verification/verus/due_leave` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether the node takes a due item of a shard. `ranks`: it ranks first for the shard. `leaving`: it drains.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (ranks && !leaving)))]
pub(super) fn takes_dues(ranks: bool, leaving: bool) -> bool {
    ranks && !leaving
}

/// Whether a claim goes back at once, with no failure counted. A node that drains starts no writer, so an act that fails
/// there says nothing of the item.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (leaving && failed)))]
pub(super) fn gives_back(leaving: bool, failed: bool) -> bool {
    leaving && failed
}
