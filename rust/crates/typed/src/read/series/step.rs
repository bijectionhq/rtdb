//! Which instants the walk of one series still owes.
//!
//! A probe walks the starts of one series inside `lo..=hi`, forward or in reverse. At each step it takes the nearest
//! start of two sources, the staged edits and the committed timeline. These decisions are what makes it take every start
//! of the window once, in order.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: series_walk
pub open spec fn within(window: Option<(i64, i64)>, at: i64) -> bool {
    window matches Some(bounds) && bounds.0 <= at <= bounds.1
}

/// Whether the walk meets `a` before `b`.
// lean-link: series_walk
pub open spec fn leads(reverse: bool, a: i64, b: i64) -> bool { if reverse { b < a } else { a < b } }

}

/// The instants of the window the walk meets before the staged start: only a committed start there is nearer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires lo <= hi, staged matches Some(at) ==> lo <= at <= hi,
    ensures
        out matches Some(gap) ==> gap.0 <= gap.1,
        forall|at: i64| #[trigger] within(out, at)
            == (lo <= at <= hi && (staged matches Some(taken) ==> leads(reverse, at, taken))),
))]
pub(super) fn gap(staged: Option<i64>, lo: i64, hi: i64, reverse: bool) -> Option<(i64, i64)> {
    match staged {
        None => Some((lo, hi)),
        Some(at) => if reverse {
            if at < hi { Some((at + 1, hi)) } else { None }
        } else {
            if lo < at { Some((lo, at - 1)) } else { None }
        },
    }
}

/// The instants of the window the walk meets after the start it took.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires lo <= at <= hi,
    ensures
        out matches Some(rest) ==> rest.0 <= rest.1,
        forall|later: i64| #[trigger] within(out, later) == (lo <= later <= hi && leads(reverse, at, later)),
))]
pub(super) fn rest(lo: i64, hi: i64, at: i64, reverse: bool) -> Option<(i64, i64)> {
    if reverse {
        if lo < at { Some((lo, at - 1)) } else { None }
    } else {
        if at < hi { Some((at + 1, hi)) } else { None }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_gap_and_the_rest_leave_out_only_the_start_itself() {
        let (min, max) = (i64::MIN, i64::MAX);
        assert_eq!(gap(None, 2, 9, false), Some((2, 9)));
        assert_eq!(gap(Some(5), 2, 9, false), Some((2, 4)));
        assert_eq!(gap(Some(5), 2, 9, true), Some((6, 9)));
        assert_eq!(gap(Some(2), 2, 9, false), None);
        assert_eq!(gap(Some(9), 2, 9, true), None);
        assert_eq!(rest(2, 9, 5, false), Some((6, 9)));
        assert_eq!(rest(2, 9, 5, true), Some((2, 4)));
        assert_eq!((gap(Some(min), min, max, false), gap(Some(max), min, max, true)), (None, None));
        assert_eq!((rest(min, max, max, false), rest(min, max, min, true)), (None, None));
    }
}
