//! Laws of the time that a restore or a fork goes back to.

use vstd::prelude::*;

use crate::instant_step::instant_settled;

verus! {

// LAW: a commit that the reader does not hold has a later time, or was acknowledged after the time had passed. The premises:
// commit times grow, so it is later than the last held one, and it was acknowledged after the end was read, which was after
// `began` had passed.
fn no_missed_commit_was_acknowledged_by_the_time(last: Option<i64>, asked: i64, began: i64, time: i64, acknowledged: i64)
    requires
        last matches Some(last) ==> time > last,
        acknowledged >= began,
{
    if instant_settled(last, asked, began) {
        assert(time > asked || acknowledged > asked);
    }
}

// LAW: a history that ends before the time settles nothing on its own. This is what a reader of a replaced segment holds.
fn a_short_history_settles_no_time(last: i64, asked: i64)
    requires last < asked,
{
    let settled = instant_settled(Some(last), asked, asked);
    assert(!settled);
}

}
