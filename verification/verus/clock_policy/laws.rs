//! What the readings of keeper time say together, by the shipped functions alone.

use crate::{
    clock_bounds::{ClockBounds, DurableTimeFact, RawSignedLower},
    stamp::stamp,
    timestamp::Timestamp,
    window::TimeWindow,
    witnessed::lapsed,
};
use vstd::prelude::*;

verus! {

/// CLOCK-POLICY-1: a keeper that runs ahead by no more than its policy admits ends no claim before its deadline.
fn a_widened_reading_ends_nothing_early(now: i64, raw: Timestamp, bounds: ClockBounds, deadline: Timestamp)
    requires
        raw.0 <= now + bounds.max_ahead_us,
{
    let floor = RawSignedLower::from_raw(raw).widen_once(bounds);
    let ended = lapsed(deadline, floor);
    assert(ended ==> deadline.0 <= now);
}

/// CLOCK-POLICY-2: a policy that stands is read back as it was written.
fn a_policy_survives_its_record(bounds: ClockBounds)
    requires
        bounds.stands(),
{
    let bytes = bounds.to_be_bytes();
    let read = ClockBounds::from_be_bytes(bytes);
    assert(bounds.wire() == bytes@);
    assert(read == Some(bounds));
}

/// CLOCK-POLICY-3: the order in which two observations are replayed changes neither the floor nor the policy.
fn a_replay_order_moves_no_floor(one: DurableTimeFact, other: DurableTimeFact) {
    let forth = one.max_floor(other);
    let back = other.max_floor(one);
    assert(forth.floor() == back.floor());
    assert(forth.policy() == back.policy());
}

/// CLOCK-POLICY-4: what a stamp has to lie above decides whether it is given and never which instant it is.
fn a_stamp_takes_nothing_from_its_floor(ceiling: Option<Timestamp>, one: Timestamp, other: Timestamp) {
    let first = stamp(ceiling, one);
    let second = stamp(ceiling, other);
    assert(first matches Some(a) ==> second matches Some(b) ==> a.at() == b.at());
}

/// CLOCK-POLICY-5: a deadline that true time has not reached is never judged past by the round that saw it.
fn a_round_judges_no_deadline_past_early(now: i64, lo: i64, hi: i64, ahead_us: u64, behind_us: u64, deadline: Timestamp)
    requires
        lo <= now + ahead_us,
        now < deadline.0,
{
    if let Some(round) = TimeWindow::from_readings(lo, hi, ahead_us, behind_us) {
        let verdict = round.judge(deadline);
        assert(!(verdict is Past));
    }
}

} // verus!
