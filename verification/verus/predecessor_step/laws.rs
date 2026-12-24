// What the callers of `predecessor_step` rely on.
use crate::predecessor_step::*;
use vstd::prelude::*;

verus! {

/// The seek and the filter over what it read find exactly the rows that ended in the window.
pub(crate) fn a_row_that_ends_in_the_window_is_read(expires: i64, after: i64, through: Option<i64>) -> (found: bool)
    ensures found == ends_between(expires, after, through),
{
    match sought_ends(after, through) {
        None => false,
        Some((from, to)) => {
            let read = from <= expires && match to { Some(end) => expires < end, None => true };
            read && ends_in(expires, after, through)
        }
    }
}

/// A guard never passes over an edit after its basis, whether or not the edit states its position.
pub(crate) fn a_later_edit_is_told_or_refused(at: Option<u64>, real: Ghost<u64>, time: i64, since: u64, clock: i64, latest: u64) -> (out: EditAt)
    requires
        at matches Some(known) ==> known == real@,
        in_order(real@, time, since, clock),
        since < real@,
    ensures
        !(out is Before),
        out matches EditAt::Told(told) ==> told == real@,
{
    edit_at(at, time, since, clock, latest)
}

/// A marker closes its unit also where the ledgers cannot answer, and an unanswered question is never taken for an open unit.
pub(crate) fn a_marked_unit_is_closed_whatever_the_ledgers_answer(unanswered: u8) -> (out: (Result<bool, u8>, Result<bool, u8>))
    ensures out.0 == Ok::<bool, u8>(true), out.1 is Err,
{
    (is_closed(Err(unanswered), true), is_closed(Err(unanswered), false))
}

/// A hold that has named a version takes no second copy of it.
pub(crate) fn a_version_that_was_named_is_not_copied_again(own: Option<bool>, absent: bool) -> (out: Copied)
    requires own != Some(false),
    ensures out is Held,
{
    copied(own, Some(true), absent)
}

}
