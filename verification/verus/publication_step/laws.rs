//! What a caller may rest on after a staged publication was refused, and what stays of its payloads.

use crate::publication_step::*;
use vstd::prelude::*;

verus! {

/// A failure that leaves the outcome open is never told as final, whichever of the two signs it has.
fn an_open_outcome_is_told_as_open(marked: bool, lost: bool)
{
    let settled = nothing_applied(marked, lost);
    assert(marked || lost ==> !settled);
}

/// A payload that the installed root names stays, and so does one that a later writer claimed.
fn a_named_payload_stays(epoch: u64, through: u64, named: bool)
{
    let goes = lets_payload_go(epoch, through, named);
    assert(named || epoch > through ==> !goes);
}

/// Once the log holds a time at or past the end of a lease, no later record finds the lease live: record times never fall.
fn a_recorded_lapse_stays(at: i64, later: i64, cutoff: i64, ordered: i64)
{
    let first = lapse(at, cutoff, ordered);
    let second = lapse(later, cutoff, ordered);
    assert(first is Recorded && later >= ordered ==> second is Recorded);
}

}
