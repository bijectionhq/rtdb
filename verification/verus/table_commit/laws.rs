// What the commit of a table group keeps (Lean `RTDB.System.Multi.FrozenGroup`).
use crate::commit_step::{TableStep, judged, table_step};
use vstd::prelude::*;

verus! {

/// Files are appended only for the pending cut, against the catalog and erase mark they were planned with.
proof fn an_append_is_for_the_pending_cut(stands: bool, unmoved: bool, empty: bool)
    requires judged(stands, unmoved, empty) == TableStep::Append,
    ensures stands, unmoved, !empty,
{
}

/// A root is cut next only where the cut stands, and never while a file still waits for its append.
pub fn a_settled_group_has_no_file(stands: bool, unmoved: bool, empty: bool) {
    let step = table_step(stands, unmoved, empty);
    assert(step == TableStep::Settled ==> stands && unmoved && empty);
}

}
