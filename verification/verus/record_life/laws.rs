// How long the records of a cell stand.
use crate::{life_step::*};
use vstd::prelude::*;

verus! {

/// RECORD-LIFE-4: a member whose lease is over takes no work at any later time.
fn an_expired_lease_stays_expired(draining: bool, expires: i64, now: i64, later: i64, reads: bool)
    requires expires <= now, now <= later,
{
    let works = takes_work(draining, expires, later, reads);
    assert(!works);
}

}
