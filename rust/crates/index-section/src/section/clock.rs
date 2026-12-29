//! When time alone can change what a range counts.
//!
//! A read names the first instant at which its answer can change without a commit, and a reader keeps the answer until
//! then. The instant may be early. One that is late would leave a wrong answer standing.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
#[cfg(verus_keep_ghost)]
use super::blocks::shown;

#[cfg(verus_keep_ghost)]
verus! {

/// The valid instant that a moving read shows at `clock`: as far after `valid_at` as `clock` is after `live_at`.
pub open spec fn instant(live_at: int, valid_at: int, clock: int) -> int { valid_at + (clock - live_at) }

/// What a slice adds at `clock` to a read of the one valid instant that moves with the clock.
pub(super) open spec fn shown_moving(from: int, to: int, expiry: int, live_at: int, valid_at: int, clock: int) -> int {
    let at = instant(live_at, valid_at, clock);
    shown(from, to, at, at + 1, clock, expiry)
}

/// `clock` is not before the read, comes before `boundary`, and lies with its valid instant below the greatest one.
pub open spec fn before(boundary: Option<i64>, live_at: int, valid_at: int, clock: int) -> bool {
    &&& live_at <= clock < i64::MAX
    &&& instant(live_at, valid_at, clock) < i64::MAX
    &&& boundary is Some ==> clock < boundary->0
}

}

/// The clock at which a moving read reaches the valid instant `boundary`. None where it has reached it, never will, or the
/// instant stands for no end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        boundary <= valid_at || boundary == i64::MAX ==> out is None,
        out is Some ==> boundary > valid_at && out->0 == live_at + (boundary - valid_at),
        boundary > valid_at && boundary < i64::MAX && out is None ==> live_at + (boundary - valid_at) > i64::MAX,
))]
pub fn clock_at_valid_boundary(live_at: i64, valid_at: i64, boundary: i64) -> Option<i64> {
    if boundary <= valid_at || boundary == i64::MAX { return None; }
    let clock = live_at as i128 + (boundary as i128 - valid_at as i128);
    if clock <= i64::MAX as i128 { Some(clock as i64) } else { None }
}

/// The instant at which an entry that is live now expires. The greatest instant stands for no expiry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some ==> out->0 == expiry && expiry < i64::MAX,
        out is None ==> expiry == i64::MAX,
))]
pub(super) fn expiry_boundary(expiry: i64) -> Option<i64> { if expiry < i64::MAX { Some(expiry) } else { None } }

/// The earlier of two instants. None is no instant.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> left is None && right is None,
        left is Some ==> out->0 <= left->0,
        right is Some ==> out->0 <= right->0,
        out is Some ==> out == left || out == right,
))]
pub(super) fn earliest(left: Option<i64>, right: Option<i64>) -> Option<i64> {
    match (left, right) {
        (Some(left), Some(right)) => Some(if right < left { right } else { left }),
        (Some(left), None) => Some(left),
        (None, right) => right,
    }
}

/// The first clock after the read at which the slice `from..to` can enter or leave a moving read, or expire. None where the
/// clock never changes what the slice adds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some ==> live_at < out->0,
        forall|clock: int| before(out, live_at as int, valid_at as int, clock) ==>
            #[trigger] shown_moving(from as int, to as int, expiry as int, live_at as int, valid_at as int, clock)
                == shown_moving(from as int, to as int, expiry as int, live_at as int, valid_at as int, live_at as int),
))]
pub(super) fn moving_boundary(from: i64, to: i64, expiry: i64, valid_at: i64, live_at: i64) -> Option<i64> {
    if expiry <= live_at || to <= valid_at { return None; }
    let admission = clock_at_valid_boundary(live_at, valid_at, from);
    if let Some(clock) = admission {
        // It expires before it is ever shown.
        if clock >= expiry { return None; }
    }
    let removal = clock_at_valid_boundary(live_at, valid_at, to);
    earliest(earliest(admission, removal), expiry_boundary(expiry))
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_moving_read_changes_at_the_first_start_end_or_expiry() {
        assert_eq!(moving_boundary(120, 160, i64::MAX, 100, 100), Some(120));
        assert_eq!(moving_boundary(90, 160, i64::MAX, 100, 1_000), Some(1_060));
        assert_eq!(moving_boundary(90, 160, 130, 100, 100), Some(130));
        assert_eq!(moving_boundary(90, i64::MAX, i64::MAX, 100, 100), None);
    }

    #[test]
    fn a_slice_that_is_never_shown_again_names_no_instant() {
        assert_eq!(moving_boundary(90, 100, i64::MAX, 100, 100), None);
        assert_eq!(moving_boundary(180, 240, 150, 100, 100), None);
        assert_eq!(moving_boundary(90, 160, 100, 100, 100), None);
    }

    #[test]
    fn an_instant_past_the_greatest_clock_is_never_reached() {
        assert_eq!(clock_at_valid_boundary(i64::MAX - 5, 0, 5), Some(i64::MAX));
        assert_eq!(clock_at_valid_boundary(i64::MAX - 5, 0, 6), None);
        assert_eq!(clock_at_valid_boundary(i64::MIN, i64::MIN, i64::MAX - 1), Some(i64::MAX - 1));
        assert_eq!(clock_at_valid_boundary(0, 0, i64::MAX), None);
    }
}
