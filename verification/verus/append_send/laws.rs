//! What a sent group and a replay of it agree on.

use crate::send_step::*;
use vstd::prelude::*;

verus! {

/// Matching generation bytes cannot carry a seal across writer epochs.
fn a_new_writer_reseals(sealed_epoch: u64, held_epoch: u64)
    requires sealed_epoch != held_epoch,
{
    let reseal = needs_reseal(sealed_epoch, held_epoch, true);
    assert(reseal);
}

/// A missed admission deadline takes precedence even if the key has also settled.
fn a_late_reservation_end_reports_expiry(lower: i64, deadline: i64, fence: i64)
    requires deadline <= lower, fence <= lower,
{
    let sends = timely(lower, Some(deadline), Some(fence));
    let result = send_timing(sends, true);
    assert(result is ExpiredReservation);
}

/// **No decision follows a witness that settled its key.** `folded` is a witness of an earlier frame or of the group itself, and
/// `fence` the first time at which a key that the group decides is settled, so a replay that folded `folded` still knows the key.
fn a_replay_still_knows_each_key(lower: i64, admit_before: Option<i64>, fence: i64, folded: i64)
    requires folded <= lower,
{
    let sent = timely(lower, admit_before, Some(fence));
    assert(sent is Goes ==> folded < fence);
}

/// Time that passes never makes a group fit to send that was not.
fn a_late_group_stays_late(lower: i64, later: i64, admit_before: Option<i64>, settles_before: Option<i64>)
    requires lower <= later,
{
    let first = timely(lower, admit_before, settles_before);
    let second = timely(later, admit_before, settles_before);
    assert(second is Goes ==> first is Goes);
}

/// **A claim that holds covers the true time.** `truth` is at or before the end of the round and what passed since it. So no
/// collector may take the objects of the group yet.
fn a_claim_that_holds_covers_the_true_time(upper: i64, passed: u64, end: i64, Ghost(truth): Ghost<int>)
    requires truth <= upper + passed,
{
    let holds = claim_holds(upper, passed, end);
    assert(holds ==> truth < end);
}

}
