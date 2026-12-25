//! Whether a head settles a time, so that a restore or a fork "as of" that time holds every commit whose time is up to it. Verus
//! area `settled_instant`.
//!
//! No clock settles a time, since a writer may grant one that lies a little behind the clock. What settles it is what the history
//! itself says of the commits to come: each has a time after the last commit, and none below the floor of the head it follows
//! (`DbHead::census_floor`), in this writer and in each later one. Where neither lies past the time yet, the writer of a quiet
//! database appends a mark of the time. A parked database has no writer, and its next one reads the fence that is raised here.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// `last` is the time of the last commit that the reader holds, and no later commit is granted a time below `floor`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (floor > asked || (last matches Some(last) && last >= asked)),
))]
pub(super) fn instant_settled(last: Option<i64>, asked: i64, floor: i64) -> bool {
    if floor > asked {
        return true;
    }
    match last {
        Some(last) => last >= asked,
        None => false,
    }
}

/// The floor that settles `asked`, or `None` where the time has not certainly passed (`now` is a lower bound of the present). A
/// floor in the future would push the times of the next commits there.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some == (asked < now),
    out matches Some(floor) ==> asked < floor <= now,
))]
pub(super) fn settling_floor(asked: i64, now: i64) -> Option<i64> {
    if asked < now { Some(asked + 1) } else { None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_time_is_settled_by_a_commit_that_reached_it_or_by_a_floor_past_it() {
        assert!(instant_settled(Some(7), 7, 0));
        assert!(instant_settled(Some(3), 7, 8));
        assert!(instant_settled(None, 7, 8));
        assert!(!instant_settled(Some(3), 7, 7));
        assert!(!instant_settled(None, 7, 7));
    }

    #[test]
    fn a_floor_settles_its_time_and_never_lies_in_the_future() {
        assert_eq!(settling_floor(7, 8), Some(8));
        assert_eq!(settling_floor(7, 7), None);
        assert_eq!(settling_floor(i64::MAX, i64::MAX), None);
        assert!(instant_settled(None, 7, settling_floor(7, 100).unwrap()));
    }
}
