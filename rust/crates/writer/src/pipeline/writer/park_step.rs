//! How long an ordered submission may wait before it is ordered again, and how often it may be probed.
//!
//! Both ends are fixed, so no refusal orders a submission again forever. `verification/verus/park_step` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn room(caller_end: Option<i64>, now: i64, limit: u64) -> int {
    match caller_end {
        None => limit as int,
        Some(end) => if end <= now {
            0
        } else if end - now < limit {
            end - now
        } else {
            limit as int
        },
    }
}

} // verus!

/// The microseconds that a submission may wait from `now` on: to the end its caller set, and at most `limit`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == room(caller_end, now, limit)))]
pub(super) fn park_room(caller_end: Option<i64>, now: i64, limit: u64) -> u64 {
    match caller_end {
        None => limit,
        Some(end) => {
            if end <= now { return 0; }
            let left = (end as i128 - now as i128) as u64;
            if left < limit { left } else { limit }
        }
    }
}

/// A deferred reservation waits at least one millisecond between attempts.
/// The caller's deadline and an applied change can both wake it earlier.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    until - now <= 1_000 ==> out == 1_000,
    1_000 < until - now <= i64::MAX ==> out == until - now,
    until - now > i64::MAX ==> out == i64::MAX as u64,
))]
pub(super) fn reservation_wait_micros(until: i64, now: i64) -> u64 {
    let remaining = park_room(Some(until), now, i64::MAX as u64);
    if remaining < 1_000 { 1_000 } else { remaining }
}

/// The round after `taken` probe rounds, or `None` once `most` were taken.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some == (taken < most),
        out is Some ==> out->0 == taken + 1,
))]
pub(super) fn next_round(taken: u32, most: u32) -> Option<u32> {
    if taken < most { Some(taken + 1) } else { None }
}

/// Whether a submission is ordered again after its wait. `heard` says that the fold can still advance, and `in_time` that the
/// deadline has not passed. Otherwise it ends with `refusal`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> heard && in_time,
    out matches Err(ending) ==> ending == refusal,
))]
pub(super) fn woken<E>(heard: bool, in_time: bool, refusal: E) -> Result<(), E> {
    if heard && in_time { Ok(()) } else { Err(refusal) }
}

/// How a submission goes on after its missing pages were read. A round that read none ends it with `refusal`, and a read that
/// ends the submission says so itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> read == Ok::<bool, E>(true),
    read == Ok::<bool, E>(false) ==> out == Err::<(), E>(refusal),
    read matches Err(ending) ==> out == Err::<(), E>(ending),
))]
pub(super) fn after_look_up<E>(read: Result<bool, E>, refusal: E) -> Result<(), E> {
    match read {
        Ok(true) => Ok(()),
        Ok(false) => Err(refusal),
        Err(ending) => Err(ending),
    }
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum RefusalAction { Wait, Lookup, Answer }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Wait <==> waits,
        out is Lookup <==> !waits && lacks_answers,
        out is Answer <==> !waits && !lacks_answers,
))]
pub(super) fn refusal_action(waits: bool, lacks_answers: bool) -> RefusalAction {
    if waits { RefusalAction::Wait }
    else if lacks_answers { RefusalAction::Lookup }
    else { RefusalAction::Answer }
}

#[cfg(test)]
#[test]
fn a_wait_ends_with_the_refusal_unless_it_was_heard_in_time() {
    assert_eq!(woken(true, true, 7), Ok(()));
    assert_eq!(woken(false, true, 7), Err(7));
    assert_eq!(woken(true, false, 7), Err(7));
    assert_eq!(after_look_up(Ok(true), 7), Ok(()));
    assert_eq!(after_look_up(Ok(false), 7), Err(7));
    assert_eq!(after_look_up(Err(9), 7), Err(9));
}

#[cfg(test)]
#[test]
fn reservation_wait_has_a_minimum_and_saturates_across_clock_extremes() {
    assert_eq!(reservation_wait_micros(i64::MIN, i64::MAX), 1_000);
    assert_eq!(reservation_wait_micros(1_000, 1), 1_000);
    assert_eq!(reservation_wait_micros(1_000, 0), 1_000);
    assert_eq!(reservation_wait_micros(1_000, -1), 1_001);
    assert_eq!(reservation_wait_micros(i64::MAX, i64::MIN), i64::MAX as u64);
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if deferred { until } else { None }),
))]
pub(super) fn deferred_until(deferred: bool, until: Option<i64>) -> Option<i64> {
    if deferred { until } else { None }
}
