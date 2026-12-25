//! What a list of a database's forks says about forks that are not on it.
//!
//! The reader of the list deletes the parent, or keeps every living copy, so a fork that it misses is lost to it. The answer
//! reads the parent's committed standing first and its lineage register after that. A fork opens its edge in that register
//! first and is judged by the standing after that, so what stood when the list began also stopped every fork that the list
//! does not name (`RTDB.Cell.ForkList`).
//!
//! `verification/verus/fork_list_step` mounts this file.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the committed head says of a parent.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ParentStands {
    /// It serves, or a suspension begins or ends and does not stand.
    Serving,
    Suspended,
    /// A terminal seal or a split ended it. Its retained cut can still be forked.
    Retained,
    /// A Drop ended it.
    Dropped,
    /// It was declared lost. Its named successor was born before that.
    Lost,
}

/// Whether a database that the list does not name can still be forked from the parent.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum ForkGrowth {
    Open,
    /// Not while the suspension stands that the answer names.
    Paused,
    Never,
}

#[cfg(verus_keep_ghost)]
verus! {

/// `prepare_fork`, `fork_root` and `loss_successor_root` refuse a parent that stands so for good, and an edge is refused by a closed register.
pub open spec fn refuses_for_good(parent: ParentStands, closed: bool) -> bool {
    closed || parent is Dropped || parent is Lost
}

} // verus!

/// `closed` is whether the parent's lineage register opens no edge any more.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Never <==> refuses_for_good(parent, closed),
        out is Paused <==> (parent is Suspended && !closed),
))]
pub const fn growth(parent: ParentStands, closed: bool) -> ForkGrowth {
    if closed { return ForkGrowth::Never; }
    match parent {
        ParentStands::Dropped | ParentStands::Lost => ForkGrowth::Never,
        ParentStands::Suspended => ForkGrowth::Paused,
        ParentStands::Serving | ParentStands::Retained => ForkGrowth::Open,
    }
}
