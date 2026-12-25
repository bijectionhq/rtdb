use vstd::prelude::*;

use crate::renewal_step::*;

verus! {

/// Whoever may hold a database at `now` has more than the lead left before the certificate ends, whether its renewal fails or
/// not, as long as the lead fits into the last third of the certificate's life.
fn a_holder_has_time_to_hand_off(not_before: i64, not_after: i64, lead: u64, jitter: u64, now: i64, failing: bool)
    requires
        not_before < not_after,
        lead <= third_of(not_before as int, not_after as int),
{
    let times = instants(not_before, not_after, lead, jitter);
    let reached = stage(now, times, not_after, failing);
    let holds = may_hold(reached);
    assert(3 * third_of(not_before as int, not_after as int) <= not_after - not_before);
    assert(holds ==> now + lead < not_after);
}

/// A turn that gained nothing is followed by a wait, so the loop never asks twice at one instant. Only the last instant that a
/// clock can say has no later one.
fn a_turn_without_gain_waits(floor: u64, ceiling: u64, before: u32, installed: bool, jitter: u64, now: i64, times: Times, not_after: i64)
    requires
        floor > 0, ceiling > 0,
        now < i64::MAX,
{
    let failures = failures_after(before, installed, now, times.renew_at);
    if failures > 0 {
        let wait = shortened(longest_pause(floor, ceiling, failures), jitter);
        let until = wake_at(now, retry_at(now, wait), times, not_after);
        assert(now < until);
    } else {
        assert(now < times.renew_at);
    }
}

/// A failed renewal is never repeated at once, however often it failed and whatever the jitter is.
fn a_failure_is_followed_by_a_pause(floor: u64, ceiling: u64, failures: u32, jitter: u64)
    requires floor > 0, ceiling > 0,
{
    let longest = longest_pause(floor, ceiling, failures);
    let wait = shortened(longest, jitter);
    assert(0 < wait <= ceiling);
}

} // verus!
