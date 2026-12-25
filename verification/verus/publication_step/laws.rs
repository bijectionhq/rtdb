//! What a caller may rest on after a staged publication was refused, and what stays of its payloads.

use crate::publication_step::*;
use vstd::prelude::*;

verus! {

/// A payload that the installed root names stays, and so does one that a later writer claimed.
fn a_named_payload_stays(epoch: u64, through: u64, named: bool)
{
    let goes = lets_payload_go(epoch, through, named);
    assert(named || epoch > through ==> !goes);
}

/// A part that was discarded is in no publication that is decided later. The record of the discard has the time `at`, which is
/// no earlier than `earliest`, later records have later times, and a Publish takes the earliest lease of its parts, `cutoff`.
fn a_discarded_part_is_published_by_nobody(until: i64, earliest: i64, at: i64, cutoff: i64, later: i64)
    requires
        earliest <= at,
        at <= later,
        cutoff <= until,
{
    let over = is_over(Some(until), earliest);
    let found = lapse(later, cutoff, at);
    assert(over ==> found is Recorded);
}

/// A part whose lease still runs at `now` stays.
fn a_part_that_can_be_published_stays(until: i64, earliest: i64, now: i64)
    requires
        earliest <= now,
        now < until,
{
    let over = is_over(Some(until), earliest);
    assert(!over);
}

/// Once the log holds a time at or past the end of a lease, no later record finds the lease live: record times never fall.
fn a_recorded_lapse_stays(at: i64, later: i64, cutoff: i64, ordered: i64)
{
    let first = lapse(at, cutoff, ordered);
    let second = lapse(later, cutoff, ordered);
    assert(first is Recorded && later >= ordered ==> second is Recorded);
}

}
