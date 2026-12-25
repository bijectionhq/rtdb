//! Laws of the turns of a followed replica, beyond the contracts.

use vstd::prelude::*;

use crate::follow_step::{Notice, ReadFailure, TurnEnd, next_pause, notice, turn_end};
use crate::publication::{Publication, publication};

verus! {

// LAW: a replica whose segment was fenced asks for no claim any more, so it shows no position that it did not show under a
// kept claim, and its last claim runs out.
pub fn a_fenced_replica_claims_nothing_new(regressed: bool, folded: u64, claimed: u64, stands: bool) {
    let end = turn_end(Some(ReadFailure::Fenced), regressed);
    let follows = matches!(end, TurnEnd::Follows | TurnEnd::ReadsAgain);
    let shown = publication(folded, claimed, stands, follows);
    assert(!(shown is Claimed));
}

// LAW: a trusted notice of a batch that the replica lacks always makes it read the log.
pub fn a_notice_of_a_missing_batch_is_followed(same_segment: Option<bool>, lsn: u64, applied: u64)
    requires applied < lsn,
{
    let told = notice(true, same_segment, lsn, applied);
    assert(told is Fetch || told is Moved);
}

// LAW: the pauses never shrink.
pub fn the_next_pause_is_no_shorter(first: u64, most: u64, before: u64)
    requires 0 < first <= before <= most,
{
    let next = next_pause(Some(before), first, most);
    assert(before <= next);
}

}
