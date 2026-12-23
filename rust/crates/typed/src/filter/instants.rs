//! When a version holds, and the instants an `unchanged` guard of the present is judged over.
//!
//! A version holds in `[from, to)`, and an open end holds for ever. A read of the present is judged again at its commit's
//! time. A change matters where its version holds at either instant, so it is asked over all of them (`through`), and an
//! unchanged version matters where it holds at only one (`moved`).

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `[from, to)` holds the instant `at`. Lean `RTDB.Transaction.GuardAnswers.shown`.
// lean-link: unchanged_guard = RTDB.Transaction.GuardAnswers.shown
// lean-link: valid_selection
pub open spec fn shown(from: i64, to: Option<i64>, at: i64) -> bool {
    &&& from <= at
    &&& to matches Some(end) ==> at < end
}

/// `[from, to)` and `[since, until)` each start before the other ends. Lean `GuardAnswers.meets`.
// lean-link: unchanged_guard = RTDB.Transaction.GuardAnswers.meets
// lean-link: valid_selection
pub open spec fn meets(from: i64, to: Option<i64>, since: i64, until: Option<i64>) -> bool {
    &&& to matches Some(end) ==> since < end
    &&& until matches Some(end) ==> from < end
}

/// A window that ends at `until` reaches past the commit. Lean `GuardAnswers.reaches`.
// lean-link: unchanged_guard = RTDB.Transaction.GuardAnswers.reaches
pub open spec fn reaches(until: Option<i64>, commit: i64) -> bool { until matches Some(end) ==> commit < end }

/// The version holds at only one of the two instants. Lean `GuardAnswers.crossed`.
// lean-link: unchanged_guard = RTDB.Transaction.GuardAnswers.crossed
pub open spec fn crossed(from: i64, to: Option<i64>, present: i64, commit: i64) -> bool {
    ||| shown(from, to, present) && !shown(from, to, commit)
    ||| !shown(from, to, present) && shown(from, to, commit)
}

/// A version that holds at either instant meets every window from the first that reaches past the second.
pub proof fn held_versions_meet(from: i64, to: Option<i64>, present: i64, commit: i64, until: Option<i64>)
    requires
        present <= commit,
        reaches(until, commit),
        shown(from, to, present) || shown(from, to, commit),
    ensures meets(from, to, present, until),
{
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == shown(from, to, at),
))]
pub fn contains(from: i64, to: Option<i64>, at: i64) -> bool {
    from <= at && match to {
        Some(end) => at < end,
        None => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == meets(from, to, since, until),
))]
pub fn overlaps(from: i64, to: Option<i64>, since: i64, until: Option<i64>) -> bool {
    (match to {
        Some(end) => since < end,
        None => true,
    }) && match until {
        Some(end) => from < end,
        None => true,
    }
}

/// The end of the window from `present` through `commit`. A commit ordered before the present gets no end: the window then
/// admits what the present does, and the judge has already refused (`Question::at`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        present <= commit ==> reaches(out, commit),
        out matches Some(end) ==> present < end,
))]
pub fn through(present: i64, commit: i64) -> Option<i64> {
    if present <= commit && commit < i64::MAX { Some(commit + 1) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == crossed(from, to, present, commit),
))]
pub fn moved(from: i64, to: Option<i64>, present: i64, commit: i64) -> bool {
    contains(from, to, present) != contains(from, to, commit)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_window_reaches_the_commit_and_no_further() {
        assert_eq!(through(5, 9), Some(10));
        assert_eq!(through(5, 5), Some(6));
        assert_eq!(through(5, 4), None);
        assert_eq!(through(5, i64::MAX), None);
        assert!(overlaps(9, None, 5, through(5, 9)));
        assert!(!overlaps(10, None, 5, through(5, 9)));
        assert!(!overlaps(0, Some(5), 5, through(5, 9)));
    }

    #[test]
    fn a_version_moves_when_it_starts_or_ends_between_the_two() {
        assert!(moved(7, None, 5, 9));
        assert!(moved(0, Some(9), 5, 9));
        assert!(!moved(6, Some(8), 5, 9));
        assert!(!moved(0, None, 5, 9));
    }
}
