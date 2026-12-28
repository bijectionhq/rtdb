// What the callers of `record_shape` rely on.
use crate::record_shape::*;
use vstd::prelude::*;

verus! {

/// The writer stamps the deadline of an erase no earlier than its commit, and its record passes.
pub(crate) fn a_deadline_at_or_after_the_commit_passes(deadline: i64, committed: i64) -> (out: bool)
    requires committed <= deadline,
    ensures out,
{
    is_erasure_stated(Some(deadline), true, committed)
}

/// No record erases without a deadline.
pub(crate) fn an_erase_without_a_deadline_never_passes(committed: i64) -> (out: bool)
    ensures !out,
{
    is_erasure_stated(None, true, committed)
}

}
