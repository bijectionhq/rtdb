//! Whether a head settles a time, so that a restore or a fork "as of" that time leaves out no commit up to it. Verus area
//! `settled_instant`.
//!
//! A cut that is found for a time is only as good as the end of the history it was searched in. The answer needs a sign that the
//! end was seen: a commit at the time or after it, since commit times only grow, or a clock that had passed the time before the
//! end was read. A writer may still grant a time that is a little behind the clock, so a commit that was acknowledged after the
//! end was read can take a time that a clock settled. The order of a restore finds it by the last commit that its operator saw.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// `last` is the time of the last commit that the reader holds. `began` is a time that had passed for certain before the end of
/// the log was read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out ==> began > asked || (last matches Some(last) && last >= asked),
    began > asked ==> out,
    (last matches Some(last) && last >= asked) ==> out,
))]
pub(super) fn instant_settled(last: Option<i64>, asked: i64, began: i64) -> bool {
    if began > asked {
        return true;
    }
    match last {
        Some(last) => last >= asked,
        None => false,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_time_is_settled_by_a_commit_that_reached_it_or_by_a_clock_that_passed_it() {
        assert!(instant_settled(Some(7), 7, 0));
        assert!(instant_settled(Some(3), 7, 8));
        assert!(instant_settled(None, 7, 8));
        assert!(!instant_settled(Some(3), 7, 7));
        assert!(!instant_settled(None, 7, 7));
    }
}
