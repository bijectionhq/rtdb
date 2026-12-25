//! How long the balancer leaves a move alone after its source took the database back.
//!
//! While a move is fenced nobody serves its database. So a move that its destination could not adopt is not ordered again at
//! once: the wait doubles each time up to an hour, and from the third time on an operator hears of it.
//! `verification/verus/balance_rest` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The longest wait. A move that was left alone for this long after its wait begins from the start.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const LONGEST_MILLIS: i64 = 60 * 60 * 1000;
/// From this time in a row on an operator hears of each one.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const TOLD_AFTER: u32 = 3;

/// The times in a row that a source took a database back from one destination.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct GivenBack {
    pub times: u32,
    /// The wall time at which the move may be ordered again.
    pub until: i64,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The wait after `times` in a row, in milliseconds.
pub open spec fn rest(times: u32) -> i64 {
    if times <= 1 { 60_000 } else if times == 2 { 120_000 } else if times == 3 { 240_000 } else if times == 4 { 480_000 }
    else if times == 5 { 960_000 } else if times == 6 { 1_920_000 } else { LONGEST_MILLIS }
}

/// The count still holds: its wait is not over for longer than the longest one.
pub open spec fn recent(held: GivenBack, now: i64) -> bool {
    now < held.until + LONGEST_MILLIS
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == rest(times)))]
fn rest_millis(times: u32) -> i64 {
    match times {
        0 | 1 => 60_000,
        2 => 120_000,
        3 => 240_000,
        4 => 480_000,
        5 => 960_000,
        6 => 1_920_000,
        _ => LONGEST_MILLIS,
    }
}

/// Whether `held` still counts at `now`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == recent(held, now)))]
pub fn counts(held: GivenBack, now: i64) -> bool {
    held.until > i64::MAX - LONGEST_MILLIS || now < held.until + LONGEST_MILLIS
}

/// The source took the database back at `now`, after what `held` says of the times before.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.times == (match held {
            Some(held) =>
                if !recent(held, now) { 1u32 } else if held.times == u32::MAX { u32::MAX } else { (held.times + 1) as u32 },
            None => 1u32,
        }),
        out.until == if now + rest(out.times) > i64::MAX { i64::MAX as int } else { now + rest(out.times) },
))]
pub fn again(held: Option<GivenBack>, now: i64) -> GivenBack {
    let times = match held {
        Some(held) => if !counts(held, now) { 1 } else if held.times == u32::MAX { u32::MAX } else { held.times + 1 },
        None => 1,
    };
    let rest = rest_millis(times);
    GivenBack { times, until: if now > i64::MAX - rest { i64::MAX } else { now + rest } }
}

/// Whether the move may be ordered at `now`. A clock that was set back by more than the longest wait ends the wait.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match held {
        Some(held) => held.until <= now || now + LONGEST_MILLIS < held.until,
        None => true,
    }),
))]
pub fn may_order(held: Option<GivenBack>, now: i64) -> bool {
    match held {
        Some(held) => held.until <= now || (now <= i64::MAX - LONGEST_MILLIS && now + LONGEST_MILLIS < held.until),
        None => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_wait_grows_and_a_quiet_hour_ends_the_count() {
        let mut held = None;
        let mut now = 1_000;
        for (times, minutes) in [(1, 1), (2, 2), (3, 4), (4, 8), (5, 16), (6, 32), (7, 60), (8, 60)] {
            let next = again(held, now);
            assert_eq!(next, GivenBack { times, until: now + minutes * 60_000 });
            assert!(!may_order(Some(next), now) && !may_order(Some(next), next.until - 1) && may_order(Some(next), next.until));
            now = next.until;
            held = Some(next);
        }
        assert_eq!(again(held, now + LONGEST_MILLIS).times, 1);
        assert!(may_order(held, 0), "the clock was set back");
        assert_eq!(again(held, i64::MAX).until, i64::MAX);
    }
}
