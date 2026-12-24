// What the callers of `witness_line` rely on.
use crate::witness_line::*;
use vstd::prelude::*;

verus! {

/// A commit up to the judged version that is not judged lies at or after a change that the parts told.
pub(crate) fn a_commit_that_is_left_out_changes_no_answer(changes: &[Option<u64>], at: u64, through: u64) -> (out: (Option<u64>, bool))
    requires at <= through,
    ensures !out.1 ==> (out.0 matches Some(first) && first <= at && told(changes@, through, first)),
{
    let first = first_change(changes, through);
    (first, is_judged(at, first, through))
}

/// The caller names a judged commit that ends the answer rather than the first change. No change that the parts told is earlier.
pub(crate) fn a_judged_commit_is_named_before_the_change(changes: &[Option<u64>], at: u64, through: u64) -> (out: bool)
    ensures out ==> at <= through && forall|change: u64| #[trigger] told(changes@, through, change) ==> at < change,
{
    let first = first_change(changes, through);
    is_judged(at, first, through)
}

/// A guard that finds the answer unchanged has no change of any part up to the judged version.
pub(crate) fn an_answer_that_holds_saw_no_told_change(changes: &[Option<u64>], expiry: Option<i64>, time: i64, through: u64) -> (out: Option<u64>)
    ensures
        out is None ==> forall|at: u64| !(#[trigger] told(changes@, through, at)),
        out matches Some(at) ==> at <= through,
{
    ended(first_change(changes, through), expiry, time, through)
}

}
