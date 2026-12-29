// How long the records of a cell stand.
use crate::{life_step::*, pending_move_step::{Begin, begin}};
use vstd::prelude::*;

verus! {

/// RECORD-LIFE-4: a member whose lease is over takes no work at any later time.
fn an_expired_lease_stays_expired(draining: bool, expires: i64, now: i64, later: i64, reads: bool)
    requires expires <= now, now <= later,
{
    let works = takes_work(draining, expires, later, reads);
    assert(!works);
}

/// No move leads from a pool to itself, and none begins over an ended database.
fn a_move_leads_to_another_pool(held: bool, same: bool, ended: bool, same_pool: bool) -> (out: Begin)
    ensures out is Open ==> !same_pool && !ended,
{
    begin(held, same, ended, same_pool)
}

}
