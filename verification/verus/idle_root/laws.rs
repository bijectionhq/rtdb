// The root an idle writer cuts (`rtdb_writer` `FlushWriter::catalog_due`).
use crate::idle_root::{IdleRoot, NewestRoot, first_root_due, idle_root, may_cut_catalog};
use vstd::prelude::*;

verus! {

/// A lapsed turn cannot remain the basis of an idle root.
pub(crate) fn a_lapsed_turn_requires_replacement(root: NewestRoot)
    requires root.complete, root.lapsed_turn,
{
    let next = idle_root(root);
    assert(next is Replace);
}

/// A withheld first root is published even when the head has not yet reached the floor.
pub(crate) fn a_withheld_first_root_is_due(head: u64, floor: u64) {
    let due = first_root_due(false, true, head, floor);
    assert(due);
}

/// A root that a table was flushed past is never replaced from the catalog alone, whatever else is wrong with it.
pub(crate) fn a_root_behind_its_tables_waits(root: NewestRoot)
    requires !root.complete,
{
    let judged = idle_root(root);
    assert(judged is Behind);
}

/// What waits to be flushed is never left out of a root that names the head.
pub fn waiting_rows_leave_the_root_to_a_flush(settled: bool, cutting: bool, rows_wait: bool, times_wait: bool)
    requires rows_wait || times_wait,
{
    let cuts = may_cut_catalog(settled, cutting, rows_wait, times_wait);
    assert(!cuts);
}

/// A database that was born here and has no record yet keeps its birth root.
pub fn an_empty_database_cuts_no_root(head: u64, floor: u64)
    requires head < floor,
{
    let cuts = first_root_due(false, false, head, floor);
    assert(!cuts);
}

}
