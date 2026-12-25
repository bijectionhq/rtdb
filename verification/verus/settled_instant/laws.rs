//! Laws of the time that a restore or a fork goes back to.

use vstd::prelude::*;

use crate::instant_step::{instant_settled, settling_floor};

verus! {

// LAW: every commit that the reader does not hold has a time after the one asked for, whenever it is acknowledged. The premises
// are the writer's: a later commit has a later time than the last one, and none below the floor of the head it follows.
fn no_later_commit_has_a_time_up_to_the_one_asked(last: Option<i64>, asked: i64, floor: i64, later: i64)
    requires
        last matches Some(last) ==> later > last,
        later >= floor,
{
    if instant_settled(last, asked, floor) {
        assert(later > asked);
    }
}

// LAW: a history that ends before the time settles nothing on its own. This is what a reader of a replaced segment holds.
fn a_short_history_settles_no_time(last: i64, asked: i64)
    requires last < asked,
{
    let settled = instant_settled(Some(last), asked, asked);
    assert(!settled);
}

// LAW: a parked database settles each time that has passed, by a fence that is raised as far as `raised`, and no fence lies in
// the future.
fn a_fence_settles_a_time_that_has_passed(last: Option<i64>, asked: i64, now: i64, raised: i64)
    requires asked < now,
{
    if let Some(floor) = settling_floor(asked, now) {
        assert(floor <= now);
        if raised >= floor {
            let settled = instant_settled(last, asked, raised);
            assert(settled);
        }
    } else {
        assert(false);
    }
}

}
