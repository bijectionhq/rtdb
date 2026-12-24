use crate::limits::{LedgerRoom, removal_due};
use vstd::prelude::*;

verus! {

/// A ledger that grows never gets room back.
fn a_growing_ledger_gains_no_room(subjects: usize, more: usize, limit: u64)
    requires subjects <= more,
{
    let before = LedgerRoom::of(subjects, limit);
    let after = LedgerRoom::of(more, limit);
    assert(subjects * 192 <= more * 192);
    assert(before is Full ==> after is Full);
    assert(after is Free ==> before is Free);
}

/// An erase whose deadline runs from its commit keeps it, whatever the window says.
fn a_punctual_erase_keeps_its_deadline(erase_by: i64, window: Option<i64>) {
    let due = removal_due(erase_by, false, window);
    assert(due == erase_by);
}

}
