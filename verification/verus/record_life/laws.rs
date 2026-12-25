// How long the records of a cell stand.
use crate::{fork_step::Phase, life_step::*};
use vstd::prelude::*;

verus! {

/// RECORD-LIFE-1: an ended attach is looked at once, so the time for which it is kept starts once.
fn the_end_of_an_attach_is_seen_once() {
    let again = goes_on(Phase::Ended, Phase::Ended, true, false);
    assert(!again);
}

/// RECORD-LIFE-2: an attached fork is never discarded, and a discarded one never attached.
fn a_fork_is_attached_or_discarded(same: bool, first_look: bool) {
    let discarded = goes_on(Phase::Attached, Phase::Discarded, same, first_look);
    let attached = goes_on(Phase::Discarding, Phase::Attached, same, first_look);
    assert(!discarded && !attached);
}

/// RECORD-LIFE-3: a longer bound never gives an earlier deadline.
fn a_deadline_grows_with_its_bound(admitted: i64, bound: u128, longer: u128)
    requires bound <= longer,
{
    let first = drop_deadline(admitted, bound);
    let second = drop_deadline(admitted, longer);
    assert(first <= second);
}

/// RECORD-LIFE-4: a member whose lease is over takes no work at any later time.
fn an_expired_lease_stays_expired(draining: bool, expires: i64, now: i64, later: i64, reads: bool)
    requires expires <= now, now <= later,
{
    let works = takes_work(draining, expires, later, reads);
    assert(!works);
}

}
