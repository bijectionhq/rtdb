//! When work still owed to an erase raises an incident, and when what is held is reviewed next.
//!
//! An erase has a legal deadline. This cannot make the work finish in time, since the store, the key home and the
//! scheduler are outside it. It makes a miss visible: every visit within the margin that leaves the erase owed pages, a
//! visit that cannot read the clock or the deadline pages too, and no review is armed past the start of the margin. A
//! due served within one margin of its instant then reports an owed erase no later than its deadline
//! (Lean `RTDB.Erase.Deadline.missed_deadline_was_paged`).
//!
//! The work that a quiet member still owes starts before paging does, so an alert says that this work did not help
//! (Lean `RTDB.Erase.Deadline.work_is_driven_before_it_pages`).
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether work still owed pages now. `from` is when paging starts, absent where the deadline could not be read, and
/// `upper` the keeper's upper bound on now, absent where no round answered.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match from {
        Some(from) => match upper { Some(upper) => from <= upper, None => true },
        None => true,
    }),
))]
pub(super) fn pages(from: Option<i64>, upper: Option<i64>) -> bool {
    match from {
        Some(from) => match upper {
            Some(upper) => from <= upper,
            None => true,
        },
        None => true,
    }
}

/// When to review again: the next regular review, but never past the start of paging. A review past the timestamp range
/// is absent.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= from,
        regular matches Some(next) ==> out <= next,
        out == from || regular == Some(out),
))]
pub(super) fn next_review(regular: Option<i64>, from: i64) -> i64 {
    match regular {
        Some(next) => if next <= from { next } else { from },
        None => from,
    }
}

/// The latest instant of the next review: the start of the work, and the start of paging once the work is `driven`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if driven { from } else { start }),
))]
pub(super) fn next_stop(driven: bool, start: i64, from: i64) -> i64 {
    if driven { from } else { start }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_unread_clock_or_deadline_pages_and_no_review_waits_past_the_margin() {
        assert!(!pages(Some(10), Some(9)));
        assert!(pages(Some(10), Some(10)));
        assert!(pages(None, Some(0)) && pages(Some(10), None));
        assert_eq!((next_review(Some(7), 10), next_review(Some(12), 10), next_review(None, 10)), (7, 10, 10));
    }

    #[test]
    fn a_review_stops_at_the_start_of_the_work_before_it_stops_at_the_page() {
        let stop = |upper| next_stop(pages(Some(5), Some(upper)), 5, 10);
        assert_eq!((stop(4), stop(5), stop(10)), (5, 10, 10));
    }
}
