// The root an idle writer cuts (`rtdb_writer` `FlushWriter::catalog_due`).
use crate::idle_root::{IdleRoot, NewestRoot, idle_root, leaves_tail};
use vstd::prelude::*;

verus! {

/// A root through the head leaves no rolled segment behind, so a tail never makes an idle writer cut a second one.
pub fn a_root_through_the_head_leaves_no_tail(rolled: bool, end: u64, limit: u64, head: u64) {
    let again = leaves_tail(rolled, end, head, limit, head);
    assert(!again);
}

/// A segment that may not drop yet is no reason for a root, which could not free it.
pub fn a_segment_over_the_limit_asks_for_no_root(rolled: bool, end: u64, through: u64, limit: u64, head: u64)
    requires limit < end,
{
    let asks = leaves_tail(rolled, end, through, limit, head);
    assert(!asks);
}

/// A root that a table was flushed past is never replaced from the catalog alone, whatever else is wrong with it.
pub fn a_root_behind_its_tables_waits(root: NewestRoot)
    requires !root.complete,
{
    let judged = idle_root(root);
    assert(judged is Behind);
}

}
