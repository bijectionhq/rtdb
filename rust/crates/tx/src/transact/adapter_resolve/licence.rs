//! Which changes to rows the frame of a typed record may hold.
//!
//! The judge derives every write of a batch from an operation, and a page of the writer from the rows that it nominates.
//! The check of a record judges nothing again, so it asks here whether an operation names the row, or the judge writes that
//! table on its own account. A decision that holds another change is refused before its append. A log can hold such a change
//! from a build that did not ask, and a replay reports it and goes on: a database never stays closed for a rule that is newer
//! than its records. The Verus area `write_licence` proves both tables over this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_typed_model::client_write::gate::Owner;

/// Whose decision the frame records.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum By {
    /// The operations of a submission.
    Batch,
    /// A page of the expiry sweep.
    Sweep,
    /// A page that reclaims ended bounds.
    Reclaim,
    /// The refusal of a submission, whose arm had no room in a bound or was refused before that.
    Refusal,
}

/// What a write does to stored rows.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, PartialOrd, Ord))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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
    /// Counts expired events in a total. It is named where the frame ends the row or the version of each event.
    Fold,
    /// Sets a definition, a global or a sample of a series, which are no typed rows.
    Declare,
}

/// What explains a change that a frame holds.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Licence {
    /// An operation, a page of the writer, or a table that the judge writes on its own account.
    Given,
    /// Nothing in the frame. A build that did not ask appended and replayed it.
    Unexplained,
    /// Nothing in the frame, and no build replayed it.
    Refused,
}

/// When a record is checked.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Occasion {
    /// The log does not hold the record yet, so a refusal costs one write.
    BeforeAppend,
    /// The log holds the record, so a refusal closes the database.
    Recorded,
}

/// What a check does about one change.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Ruling { Pass, Report, Refuse }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Pass <==> licence is Given,
        out is Report <==> licence is Unexplained && occasion is Recorded,
))]
pub(super) fn ruling(occasion: Occasion, licence: Licence) -> Ruling {
    match licence {
        Licence::Given => Ruling::Pass,
        Licence::Unexplained => match occasion { Occasion::Recorded => Ruling::Report, Occasion::BeforeAppend => Ruling::Refuse },
        Licence::Refused => Ruling::Refuse,
    }
}

/// What the operations of an arm say about one row, in what they ask for by its key, its table and its units.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Default, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Asks {
    /// An operation names the row by its key and asks for this change.
    pub(super) row: bool,
    /// An operation drops the table.
    pub(super) table: bool,
    /// An erase names the units under which the row is erased.
    pub(super) units: bool,
    /// An erase under a hold keeps copies in this table.
    pub(super) copies: bool,
}

/// Whether an operation asks for `change` to a row of which the operations say `asks`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match change {
        Change::Put => asks.row || asks.table || asks.copies,
        Change::Erase => asks.units,
        Change::Drop => asks.table,
        Change::RemoveAlways | Change::RemoveFromCommit | Change::RemoveInterval | Change::Fold => asks.row,
        Change::EndExpiries => false,
        Change::Declare => true,
    },
))]
pub(super) fn names(change: Change, asks: Asks) -> bool {
    match change {
        Change::Put => asks.row || asks.table || asks.copies,
        Change::Erase => asks.units,
        Change::Drop => asks.table,
        Change::RemoveAlways | Change::RemoveFromCommit | Change::RemoveInterval | Change::Fold => asks.row,
        Change::EndExpiries => false,
        Change::Declare => true,
    }
}

/// What explains `change` to a row of a table of `owner` in the frame of a decision `by`. `named` says that an operation of
/// the batch asks for this change, and `bare` that the change depends on no erasure unit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        by is Sweep && !(change is Fold) ==> (out is Given) == (change is RemoveAlways || change is EndExpiries
            || (owner is Bounds && bare && (change is Put || change is RemoveFromCommit))),
        by is Reclaim ==> (out is Given) == (owner is Bounds && change is RemoveAlways && bare),
        by is Refusal ==> (out is Given) == (owner is Bounds && bare
            && (change is Put || change is RemoveFromCommit || change is RemoveAlways)),
        by is Batch && change is EndExpiries ==> !(out is Given),
        change is Fold ==> (out is Given) == (named && !(by is Reclaim) && !(by is Refusal)),
        change is Declare ==> (out is Given) == (by is Batch),
        by is Batch && (change is Erase || change is Drop || change is RemoveInterval) ==> (out is Given) == named,
        by is Batch && change is Put ==> (out is Given) == (named || owner is Bounds || owner is Bindings),
        by is Batch && change is RemoveFromCommit ==> (out is Given) == (named || (owner is Bounds && bare)),
        by is Batch && change is RemoveAlways ==> (out is Given)
            == ((named && (owner is Bindings ==> bare)) || (owner is Bounds && bare)),
        !(out is Given) ==> (out is Unexplained) == (by is Batch
            && (change is Put || change is Erase || change is Drop || (change is RemoveFromCommit && bare))),
))]
pub(super) fn licensed(by: By, owner: Owner, change: Change, named: bool, bare: bool) -> Licence {
    let bounds = match owner { Owner::Bounds => true, _ => false };
    let bindings = match owner { Owner::Bindings => true, _ => false };
    let given = match by {
        By::Sweep => match change {
            Change::RemoveAlways | Change::EndExpiries => true,
            // A bound that counted a deleted row gets its quantity back.
            Change::Put | Change::RemoveFromCommit => bounds && bare,
            Change::Fold => named,
            _ => false,
        },
        By::Reclaim => bounds && bare && match change { Change::RemoveAlways => true, _ => false },
        By::Refusal => bounds && bare && match change {
            Change::Put | Change::RemoveFromCommit | Change::RemoveAlways => true,
            _ => false,
        },
        By::Batch => match change {
            Change::Put => named || bounds || bindings,
            Change::Erase | Change::Drop | Change::RemoveInterval | Change::Fold => named,
            Change::RemoveFromCommit => named || (bounds && bare),
            Change::RemoveAlways => (named && (bare || !bindings)) || (bounds && bare),
            Change::EndExpiries => false,
            Change::Declare => true,
        },
    };
    let replayed = match by {
        By::Batch => match change {
            Change::Put | Change::Erase | Change::Drop => true,
            Change::RemoveFromCommit => bare,
            _ => false,
        },
        _ => false,
    };
    if given { Licence::Given } else if replayed { Licence::Unexplained } else { Licence::Refused }
}
