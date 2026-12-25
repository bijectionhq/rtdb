//! What the writer does with prepared work of a cut at its commit: a table group, or the root over it.
//!
//! `verification/verus/table_commit` mounts this file. The link area `table_commit` proves `judged` equal to Lean
//! `RTDB.System.Multi.FrozenGroup.commit` for a group whose files are all recorded.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether prepared work still belongs to the state it is committed in.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Standing {
    /// The cut that the work was prepared for is no longer the pending one, so the work is discarded.
    Stale,
    /// The state that the work was planned against moved, so the work is prepared again.
    Overtaken,
    Current,
}

/// The answer to one prepared table group, in the order the checks are made.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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

pub open spec fn standing_of(stands: bool, unmoved: bool) -> Standing {
    if !stands { Standing::Stale } else if !unmoved { Standing::Overtaken } else { Standing::Current }
}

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

/// `stands` says that the pending cut is the one the work was prepared for, and `unmoved` that what it was planned against
/// has not changed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == standing_of(stands, unmoved)))]
pub fn standing(stands: bool, unmoved: bool) -> Standing {
    if !stands { return Standing::Stale; }
    if unmoved { Standing::Current } else { Standing::Overtaken }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == judged(stands, unmoved, empty)))]
pub fn table_step(stands: bool, unmoved: bool, empty: bool) -> TableStep {
    match standing(stands, unmoved) {
        Standing::Stale => TableStep::Stale,
        Standing::Overtaken => TableStep::Overtaken,
        Standing::Current => if empty { TableStep::Settled } else { TableStep::Append },
    }
}
