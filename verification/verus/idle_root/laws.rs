// The root an idle writer cuts (`rtdb_writer` `FlushWriter::catalog_due`).
use crate::idle_root::{IdleRoot, NewestRoot, first_root_due, idle_root, leaves_tail, may_cut_catalog};
use vstd::prelude::*;

verus! {

/// A root through the head leaves no rolled segment behind, so a tail never makes an idle writer cut a second one.
pub(crate) fn a_root_through_the_head_leaves_no_tail(rolled: bool, end: u64, limit: u64, head: u64) {
    let again = leaves_tail(rolled, end, head, limit, head);
    assert(!again);
}

/// A segment that may not drop yet is no reason for a root, which could not free it.
pub(crate) fn a_segment_over_the_limit_asks_for_no_root(rolled: bool, end: u64, through: u64, limit: u64, head: u64)
    requires limit < end,
{
    let asks = leaves_tail(rolled, end, through, limit, head);
    assert(!asks);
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
