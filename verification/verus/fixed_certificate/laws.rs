// The standing of a certificate that nobody renews.
use crate::standing_step::*;
use vstd::prelude::*;

verus! {

/// FIXED-CERTIFICATE-1: a process with a certificate that has ended never counts as serving, and it hands off its holdings the
/// whole lead before that.
fn it_hands_off_before_the_end(not_before: i64, not_after: i64, lead: u64, now: i64)
    requires not_before <= now,
{
    let hand_off = hand_off_at(not_before, not_after, lead);
    let reached = phase(now, hand_off, not_after);
    assert(now + lead >= not_after ==> !(reached is Serving));
    assert(now >= not_after ==> reached is Expired);
}

/// FIXED-CERTIFICATE-2: no change of the standing is slept through. Up to the instant of the next look the phase stays, and the
/// looks stop only when the certificate has ended.
fn no_change_is_slept_through(not_before: i64, not_after: i64, lead: u64, now: i64, between: i64)
    requires not_before <= not_after, now <= between,
{
    let hand_off = hand_off_at(not_before, not_after, lead);
    let reached = phase(now, hand_off, not_after);
    let later = phase(between, hand_off, not_after);
    match next_change(now, hand_off, not_after) {
        Some(next) => { assert(between < next ==> later == reached); }
        None => { assert(reached is Expired && later is Expired); }
    }
}

}
