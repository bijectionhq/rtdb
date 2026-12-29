// How the waits compare.

use vstd::prelude::*;

use crate::wait_step::*;

verus! {

/// KEY-WAITS-1: one time more never shortens the wait.
fn a_time_more_waits_no_less(first: u64, times: u32, most: u64)
    requires times < u32::MAX,
{
    let wait = doubled(first, times, most);
    let next = doubled(first, times + 1, most);
    proof {
        let now = twice(times as nat);
        assert(twice((times + 1) as nat) == 2 * now) by { reveal(twice); }
        assert(first * (2 * now) >= first * now) by (nonlinear_arith) requires first >= 0, now >= 0;
    }
    assert(next >= wait);
}

/// KEY-WAITS-2: a seat is tested again at the latest once the longest wait has passed.
fn no_test_waits_past_the_most(alike: u32, since: u64, first: u64, most: u64)
    requires since >= most,
{
    let due = test_due(Some((alike, since)), first, most);
    assert(due);
}

}
