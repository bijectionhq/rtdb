//! What the writer does with a prepared table group at its commit.
//!
//! `verification/verus/table_commit` mounts this file. The link area `table_commit` proves `judged` equal to Lean
//! `RTDB.System.Multi.FrozenGroup.commit` for a group whose files are all recorded.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The answer to one prepared table group, in the order the checks are made.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
// lean-link: table_commit
pub enum TableStep {
    /// The cut the group was prepared for is no longer the pending one, so the work is discarded.
    Stale,
    /// The catalog or an erase ledger moved since the group was planned, so the group is prepared again.
    Overtaken,
    /// The cut froze nothing that a file must hold, so nothing is appended and its root is next.
    Settled,
    /// The group is appended, if the upload lease still outlasts the commit margin.
    Append,
}

#[cfg(verus_keep_ghost)]
verus! {

/// `stands` says that the pending cut is the group's own, `unmoved` that the catalog and the erase mark are those it was
/// planned against, and `empty` that it names no file.
// lean-link: table_commit = RTDB.System.Multi.FrozenGroup.commit
pub open spec fn judged(stands: bool, unmoved: bool, empty: bool) -> TableStep {
    if !stands {
        TableStep::Stale
    } else if !unmoved {
        TableStep::Overtaken
    } else if empty {
        TableStep::Settled
    } else {
        TableStep::Append
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == judged(stands, unmoved, empty)))]
pub fn table_step(stands: bool, unmoved: bool, empty: bool) -> TableStep {
    if !stands { return TableStep::Stale; }
    if !unmoved { return TableStep::Overtaken; }
    if empty { TableStep::Settled } else { TableStep::Append }
}
