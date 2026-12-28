//! Composition laws for the decisions of family publications, fork cuts, typed reads and ranked states.

use crate::{family_w29_step as family, fork_w29_step as fork, ranked_state_w29_step as ranked, read_w29_step as read};
use vstd::prelude::*;

verus! {

/// Waiting erases only go forward: no publication goes back to an erase that a later one replaced.
proof fn waiting_erases_only_go_forward(first: Option<u64>, second: Option<u64>, third: Option<u64>)
    ensures
        !family::newer(first, first),
        family::newer(first, second) ==> !family::newer(second, first),
        family::newer(first, second) && family::newer(second, third) ==> family::newer(first, third),
{
}

/// A fresh member starts with no prior erase and no discarded payload.
fn first_erase_replaces_at_admission(birth: u64, epoch: u64, debt: Option<u64>) {
    let choice = family::admission(false, false, birth, epoch, debt.is_some());
    let fresh = family::birth_is_new(birth, epoch);
    let replace = family::replaces_payload(false, None, debt);
    assert((choice is StaleBirth) <==> !fresh);
    assert((choice is Replace) <==> (fresh && replace));
    assert((choice is Keep) <==> (fresh && !replace));
}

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

/// The bytes of a reused bucket come back exactly: what a row adds and the bucket's own bytes make the whole.
proof fn a_reused_bucket_is_counted_once(total: u64, bucket: u64, fanout: usize)
    requires fanout > 0, bucket <= total,
    ensures
        read::summed(ranked::unshared(total, bucket, fanout), Some(bucket)) == Some(total),
        ranked::unshared(total, bucket, 0) == Some(total),
{
}

}
