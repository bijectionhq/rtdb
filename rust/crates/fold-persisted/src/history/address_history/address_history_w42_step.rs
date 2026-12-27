//! Which containers lose their last posting when a signed row address is removed.
//!
//! `verification/verus/w42_a04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
pub(super) enum Prune {
    Nothing,
    Place,
    Table,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn pruning(empty: bool, places: usize) -> Prune {
    if !empty || places == 0 { Prune::Nothing }
    else if places == 1 { Prune::Table }
    else { Prune::Place }
}

}

/// The caller has just removed a posting from a place still in the table.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires places > 0,
    ensures out == pruning(empty, places),
))]
pub(super) fn prune(empty: bool, places: usize) -> Prune {
    if !empty { return Prune::Nothing; }
    if places == 1 { Prune::Table } else { Prune::Place }
}
