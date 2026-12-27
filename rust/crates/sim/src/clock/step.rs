//! Deadline comparisons use nanoseconds. The wall clock counts signed microseconds.
#![allow(unexpected_cfgs)]

#[cfg(not(verus_keep_ghost))]
use std::time::Duration;
#[cfg(verus_keep_ghost)]
use {crate::Duration, vstd::prelude::*};

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: sim_values = RTDB.Serve.SimValues.due
pub open spec fn due_spec(now: u128, deadline: u128) -> bool {
    now >= deadline
}

// lean-link: sim_values = RTDB.Serve.SimValues.wakeThrough
pub open spec fn wake_through(now: u128, target: u128) -> u128 {
    if target > now { target } else { now }
}

// lean-link: sim_values = RTDB.Serve.SimValues.wallRange
pub open spec fn wall_range(value: int) -> int {
    if value > i64::MAX { i64::MAX as int }
    else if value < i64::MIN { i64::MIN as int }
    else { value }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> due_spec(now, deadline)))]
fn due(now: u128, deadline: u128) -> bool { deadline <= now }

/// The ordered map keeps keys at and above this boundary.
/// The last seat is the sentinel after all sleepers at the effective deadline.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0.0 == wake_through(now.0, target.0),
        out.1 == u64::MAX,
))]
pub(super) fn wake_boundary(now: Duration, target: Duration) -> (Duration, u64) {
    let through = if due(target.as_nanos(), now.as_nanos()) { target } else { now };
    (through, u64::MAX)
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq))]
pub(super) enum Wait {
    Ready,
    Reserve,
    Replace(u64),
}

/// Replacing a waker preserves its place among sleepers with the same deadline.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Wait::Ready => due_spec(now, deadline),
        Wait::Reserve => !due_spec(now, deadline) && seat.is_none(),
        Wait::Replace(index) => !due_spec(now, deadline) && seat == Some(index),
    },
))]
pub(super) fn registration(now: u128, deadline: u128, seat: Option<u64>) -> Wait {
    if due(now, deadline) { return Wait::Ready; }
    match seat { Some(index) => Wait::Replace(index), None => Wait::Reserve }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == wall_range(base as int + delta as int),
))]
fn add_micros(base: i64, delta: i64) -> i64 {
    let sum = base as i128 + delta as i128;
    if sum > i64::MAX as i128 { i64::MAX }
    else if sum < i64::MIN as i128 { i64::MIN }
    else { sum as i64 }
}

/// Elapsed time saturates before adding the epoch, and skew applies to that reading.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == wall_range(wall_range(epoch as int + wall_range(elapsed as int)) + skew as int),
))]
pub(super) fn wall_micros(epoch: i64, elapsed: u128, skew: i64) -> i64 {
    let elapsed = if elapsed > i64::MAX as u128 { i64::MAX } else { elapsed as i64 };
    add_micros(add_micros(epoch, elapsed), skew)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn waking_includes_every_seat_at_the_deadline_and_never_rewinds() {
        let earlier = Duration::from_nanos(5);
        let now = Duration::from_nanos(6);
        let later = Duration::from_nanos(7);
        let boundary = wake_boundary(now, earlier);
        assert_eq!(boundary, wake_boundary(now, now));
        assert!((now, u64::MAX - 1) < boundary);
        assert!((later, 0) > boundary);
        assert_eq!(wake_boundary(now, later), (later, u64::MAX));
    }

    #[test]
    fn only_a_new_future_wait_reserves_a_seat() {
        assert_eq!(registration(8, 9, None), Wait::Reserve);
        assert_eq!(registration(8, 9, Some(7)), Wait::Replace(7));
        assert_eq!(registration(9, 9, Some(7)), Wait::Ready);
        assert_eq!(registration(10, 9, None), Wait::Ready);
    }

    #[test]
    fn wall_saturates_each_reading_before_applying_the_next_offset() {
        assert_eq!(wall_micros(-5, u128::MAX, 1), i64::MAX - 4);
        assert_eq!(wall_micros(i64::MAX, 1, -3), i64::MAX - 3);
        assert_eq!(wall_micros(i64::MIN, 1, -3), i64::MIN);
        assert_eq!(wall_micros(1, 1, i64::MAX), i64::MAX);
    }
}
