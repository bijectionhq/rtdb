//! `TrieKey::may_hold_at` over the date a file's key spells.

use crate::{dated_file::{date_end, last_end, may_hold}, probe_step::{Marks, all_marked, mark_all}};
use vstd::prelude::*;

verus! {

/// A version valid until `valid_to` and superseded at `closed` is current at the valid and the system time.
pub open spec fn within(valid: i64, system: i64, valid_to: i64, closed: i64) -> bool {
    valid < valid_to && system < closed
}

/// DATED-FILE-1: a file that `may_hold_at` leaves unread holds no version current at a valid and a system time both at or
/// after the floor, when its date passes the last coordinate of each of its versions.
fn a_skipped_file_answers_nothing(days: Option<i64>, floor: i64) -> (reads: bool)
    ensures
        !reads ==> days is Some && forall|valid_to: i64, closed: i64, valid: i64, system: i64|
            last_end(valid_to, closed) <= days->0 * 86_400_000_000 && floor <= valid && floor <= system
                ==> !(#[trigger] within(valid, system, valid_to, closed)),
{
    may_hold(date_end(days), floor)
}

/// UNIT-FILTER-1: a filter finds a value that was added to it, whatever was in it before and whatever is added later.
fn an_added_value_is_found<M: Marks, const K: usize>(marks: &mut M, added: &[u32; K], later: &[u32; K]) -> (found: bool)
    ensures found,
{
    mark_all(marks, added);
    mark_all(marks, later);
    all_marked(marks, added)
}

}
