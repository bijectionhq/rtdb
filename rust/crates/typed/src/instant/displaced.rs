//! Which starts of a series the staged edits displace. A start that is displaced and still read comes back from the dead, and
//! one that is passed over without being displaced is lost.
//!
//! `verification/verus/time_spans` mounts this file. A range is given by its first and its last instant, so none needs a
//! successor of `i64::MAX`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn within(range: Option<(i64, i64)>, at: i64) -> bool {
    range matches Some(bounds) && bounds.0 <= at <= bounds.1
}

}

/// The instants of `[from, to)`, or none where it is empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(range) ==> range.0 <= range.1,
        forall|at: i64| #[trigger] within(out, at) == (from <= at && (to matches Some(end) ==> at < end)),
))]
#[allow(clippy::arithmetic_side_effects, reason = "Verus proves the differences in range.")]
pub(crate) fn extent(from: i64, to: Option<i64>) -> Option<(i64, i64)> {
    match to {
        Some(end) => if from < end { Some((from, end - 1)) } else { None },
        None => Some((from, i64::MAX)),
    }
}

/// Two ranges that meet, as one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires a.0 <= a.1, b.0 <= b.1, a.0 <= b.1, b.0 <= a.1,
    ensures
        out.0 <= out.1,
        forall|at: i64| #[trigger] within(Some(out), at) == (within(Some(a), at) || within(Some(b), at)),
))]
pub(crate) fn joined(a: (i64, i64), b: (i64, i64)) -> (i64, i64) {
    (if a.0 < b.0 { a.0 } else { b.0 }, if a.1 > b.1 { a.1 } else { b.1 })
}

/// The part of `lo..=hi` that a walk meets behind the displaced range `mask`, or before it where the walk is in reverse.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires lo <= hi, mask.0 <= mask.1,
    ensures
        out matches Some(rest) ==> rest.0 <= rest.1,
        forall|at: i64| #[trigger] within(out, at) == (lo <= at <= hi && if reverse { at < mask.0 } else { mask.1 < at }),
))]
#[allow(clippy::arithmetic_side_effects, reason = "Verus proves the sums in range.")]
pub(crate) fn past(lo: i64, hi: i64, mask: (i64, i64), reverse: bool) -> Option<(i64, i64)> {
    if reverse {
        if mask.0 <= lo { None } else if mask.0 > hi { Some((lo, hi)) } else { Some((lo, mask.0 - 1)) }
    } else {
        if mask.1 >= hi { None } else if mask.1 < lo { Some((lo, hi)) } else { Some((mask.1 + 1, hi)) }
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_displaced_range_leaves_both_sides_of_it() {
        let (min, max) = (i64::MIN, i64::MAX);
        assert_eq!([extent(3, Some(5)), extent(3, Some(3)), extent(min, None)], [Some((3, 4)), None, Some((min, max))]);
        assert_eq!(joined((2, 7), (4, 9)), (2, 9));
        assert_eq!([past(0, 9, (3, 5), true), past(0, 9, (3, 5), false)], [Some((0, 2)), Some((6, 9))]);
        assert_eq!([past(4, 9, (3, 5), true), past(0, 5, (3, 5), false)], [None, None]);
        assert_eq!([past(min, max, (min, 5), true), past(min, max, (5, max), false)], [None, None]);
    }
}
