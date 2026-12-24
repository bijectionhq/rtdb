use crate::limits::{charged, LedgerRoom, removal_due, SUBJECT_BYTES};
use vstd::prelude::*;

verus! {

proof fn a_ledger_that_grows_costs_more(subjects: nat, more: nat)
    requires subjects <= more,
    ensures charged(subjects) <= charged(more),
{
    assert(subjects * SUBJECT_BYTES <= more * SUBJECT_BYTES) by (nonlinear_arith) requires subjects <= more;
}

/// A ledger that grows never gets room back.
fn a_growing_ledger_gains_no_room(subjects: usize, more: usize, limit: u64)
    requires subjects <= more,
{
    let before = LedgerRoom::of(subjects, limit);
    let after = LedgerRoom::of(more, limit);
    proof { a_ledger_that_grows_costs_more(subjects as nat, more as nat); }
    assert(before is Full ==> after is Full);
    assert(after is Free ==> before is Free);
}

/// An erase whose deadline runs from its commit keeps it, whatever the window says.
fn a_punctual_erase_keeps_its_deadline(erase_by: i64, window: Option<i64>) {
    let due = removal_due(erase_by, false, window);
    assert(due == erase_by);
}

}
