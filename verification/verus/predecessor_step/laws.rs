// What the callers of `predecessor_step` rely on.
use crate::predecessor_step::*;
use vstd::prelude::*;

verus! {

/// The seek and the filter over what it read find exactly the rows that ended in the window.
pub(crate) fn a_row_that_ends_in_the_window_is_read(expires: i64, after: i64, through: Option<i64>) -> (found: bool)
    ensures found == ends_in_spec(expires, after, through),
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
pub(crate) fn a_later_edit_is_told_or_refused(at: Option<u64>, actual: Ghost<u64>, time: i64, since: u64, clock: i64, latest: u64) -> (out: EditAt)
    requires
        at matches Some(known) ==> known == actual@,
        in_order(actual@, time, since, clock),
        since < actual@,
    ensures
        !(out is Before),
        out matches EditAt::Told(told) ==> told == actual@,
        (out is Untold) == (at is None),
        (out is Ahead) == (at is Some && actual@ > latest),
{
    let edit = edit_at(at, time, since, clock, latest);
    let borrowed = &edit;
    *borrowed
}

/// A marker closes its unit also where the ledgers cannot answer, and an unanswered question is never taken for an open unit.
pub(crate) fn a_marked_unit_is_closed_whatever_the_ledgers_answer(unanswered: u8) -> (out: (Result<bool, u8>, Result<bool, u8>))
    ensures out.0 == Ok::<bool, u8>(true), out.1 is Err,
{
    (is_closed(Err(unanswered), true), is_closed(Err(unanswered), false))
}

/// A lower bound alone cannot provide the exclusive end of an expiry seek.
pub(crate) fn an_unbounded_expiry_without_a_unit_scans_places(lower: Option<i64>) -> (out: GuardSeek)
    ensures out is Places,
{
    seek_of(false, None, bounded_expiry(Some((lower, None))), false)
}

/// A write takes a unit for open only where the ledgers said that they do not have it and the marker row was read without a marker.
pub(crate) fn an_open_unit_was_asked_of_both(ledgers: Result<bool, u8>, marker: Result<Option<bool>, u8>) -> (open: bool)
    ensures open ==> ledgers == Ok::<bool, u8>(false) && (marker matches Ok(told) && told != Some(true)),
{
    let out = closed_unit(ledgers, || -> (read: Result<Option<bool>, u8>) ensures read == marker { marker });
    match out {
        Ok(closed) => !closed,
        Err(_) => false,
    }
}

/// A row that its label hides is found by the seek of its table, so the judge can refuse the guard for it.
pub(crate) fn a_governed_guard_seeks_every_row_of_its_places(unit: Option<[u8; 32]>, ends: Option<(Option<i64>, i64)>, every_place: bool)
    -> (out: GuardSeek)
    ensures out is Places,
{
    seek_of(true, unit, ends, every_place)
}

}
