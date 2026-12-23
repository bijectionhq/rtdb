//! Which changes to rows the frame of a typed record may hold.
//!
//! The judge derives every write of a batch from an operation, and a page of the writer from the rows that it nominates.
//! A replay judges nothing again, so it asks here whether an operation names the row, or the judge writes that table on its
//! own account. The Verus area `write_licence` proves the table over this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_typed::client_write::gate::Owner;

/// Whose decision the frame records.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug))]
pub(super) enum By {
    /// The operations of a submission.
    Batch,
    /// A page of the expiry sweep.
    Sweep,
    /// A page that reclaims ended bounds.
    Reclaim,
}

/// What a write does to stored rows.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug))]
pub(super) enum Change {
    Put,
    Erase,
    Drop,
    /// Ends a row over all valid time.
    RemoveAlways,
    /// Ends a row from the commit on.
    RemoveFromCommit,
    /// Ends a row over a stated interval.
    RemoveInterval,
    /// Ends expiry postings and touches no row.
    EndExpiries,
}

/// Whether the frame of a decision `by` may hold `change` to a row of a table of `owner`. `named` says that an operation of
/// the batch asks for this change, and `bare` that the change depends on no erasure unit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        by is Sweep ==> out == (change is RemoveAlways || change is EndExpiries),
        by is Reclaim ==> out == (owner is Bounds && change is RemoveAlways && bare),
        by is Batch && change is EndExpiries ==> !out,
        by is Batch && (change is Erase || change is Drop || change is RemoveInterval) ==> out == named,
        by is Batch && change is Put ==> out == (named || owner is Bounds || owner is Bindings),
        by is Batch && change is RemoveFromCommit ==> out == (named || (owner is Bounds && bare)),
        by is Batch && change is RemoveAlways ==> out == (named && (owner is Bindings ==> bare)),
))]
pub(super) fn licensed(by: By, owner: Owner, change: Change, named: bool, bare: bool) -> bool {
    let bounds = match owner { Owner::Bounds => true, _ => false };
    let bindings = match owner { Owner::Bindings => true, _ => false };
    match by {
        By::Sweep => match change { Change::RemoveAlways | Change::EndExpiries => true, _ => false },
        By::Reclaim => bounds && bare && match change { Change::RemoveAlways => true, _ => false },
        By::Batch => match change {
            Change::Put => named || bounds || bindings,
            Change::Erase | Change::Drop | Change::RemoveInterval => named,
            Change::RemoveFromCommit => named || (bounds && bare),
            Change::RemoveAlways => named && (bare || !bindings),
            Change::EndExpiries => false,
        },
    }
}
