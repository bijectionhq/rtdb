//! Fork cuts, typed page bounds and seeks.

use crate::{fork_w29_step as fork, read_w29_step as read};
use vstd::prelude::*;

verus! {

/// The time of a cut does not depend on how its three sources are grouped, and the filter's time wins.
proof fn a_cut_has_one_time(filtered: Option<i64>, exact: Option<i64>, recorded: Option<i64>)
    ensures
        fork::first(fork::first(filtered, exact), recorded) == fork::first(filtered, fork::first(exact, recorded)),
        filtered is Some ==> fork::first(filtered, fork::first(exact, recorded)) == filtered,
{
}

/// A staging attempt that starts later never expires earlier, also at the end of the clock.
proof fn a_later_attempt_expires_no_earlier(hi: i64, later: i64, bound: i64)
    requires hi <= later,
    ensures
        fork::clamped(hi as int + bound as int) <= fork::clamped(later as int + bound as int),
        i64::MIN <= fork::clamped(hi as int + bound as int) <= i64::MAX,
{
}

/// The count of a window is the same in every order of its ranges, and one unknown range leaves it unknown.
proof fn a_window_counts_in_any_order(total: Option<u64>, one: Option<u64>, other: Option<u64>)
    ensures
        read::summed(read::summed(total, one), other) == read::summed(read::summed(total, other), one),
        read::summed(read::summed(total, None), other) is None,
{
}

/// A page below the largest limit asks for an entry past it, and a larger limit never asks for fewer.
proof fn a_page_sees_past_its_limit(limit: usize, larger: usize)
    requires limit < larger,
    ensures limit < read::one_more(limit) <= read::one_more(larger),
{
}

}
