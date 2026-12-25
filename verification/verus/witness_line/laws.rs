// What the callers of `witness_line` rely on.
use crate::witness_line::*;
use crate::{coord::Version, timestamp::Timestamp};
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

/// A guard passes by a witness only where a read opened it and saw no change, and where no row that it read has expired.
pub(crate) fn a_guard_passes_by_an_opened_witness_alone(read: Option<&WitnessCheck>, time: Timestamp, through: Version) -> (out: bool)
    ensures out ==> (read matches Some(WitnessCheck::Checked { first: None, expiry }) && (expiry matches Some(at) ==> time.0 < at.0)),
{
    match witnessed(read, time, through) {
        Ok(end) => end.is_none(),
        Err(_) => false,
    }
}

/// The same for a held answer.
pub(crate) fn a_guard_passes_by_an_opened_answer_alone(read: Option<&WitnessCheck>) -> (out: bool)
    ensures out ==> (read matches Some(WitnessCheck::Checked { first: None, .. })),
{
    match answered(read) {
        Ok(first) => first.is_none(),
        Err(_) => false,
    }
}

}
