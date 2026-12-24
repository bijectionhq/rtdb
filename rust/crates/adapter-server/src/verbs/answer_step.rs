//! What an answer must say to be the answer to its question. Verus area `answer_fit`.
//!
//! The port that answers a verb holds the state. The verb holds the question, and gives no answer of another one: a page, a
//! handoff, a pin or a raise that does not fit is an error of this server, and never a wrong answer to the caller.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::acknowledge_step::Reach;
#[cfg(verus_keep_ghost)]
use super::acknowledge_step::covered;

/// Whether a restore that kept the history through `cap` and marked itself at `at` undid what a reader at `after` holds next.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (cap <= after && after < at)))]
pub(super) fn restore_meets(cap: u64, at: u64, after: u64) -> bool {
    cap <= after && after < at
}

/// Whether a handoff took over from the epoch that the caller named, and claimed the one that follows it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == ((named is None || named->0 == observed) && claimed == observed + 1),
))]
pub(super) fn handoff_fits(named: Option<u64>, observed: u64, claimed: u64) -> bool {
    let predecessor = match named {
        None => true,
        Some(named) => named == observed,
    };
    predecessor && observed < u64::MAX && claimed == observed + 1
}

/// Whether the cut that records a pin follows the cursor that it holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (cut > cursor)))]
pub(super) fn pin_fits(cursor: u64, cut: u64) -> bool { cut > cursor }

/// Where a raise of the history floor went.
#[derive(Clone, Copy)]
pub(super) struct Raise {
    /// The floor that the answer says was asked for.
    pub(super) requested: u64,
    pub(super) raised_to: u64,
    /// The cut of the holder that kept the floor lower.
    pub(super) clamp: Option<u64>,
}

/// Whether the raise answers the one to `asked`. It goes to what was asked, or to the clamp that lies below it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (raise.requested == asked && (match raise.clamp {
        None => raise.raised_to == asked,
        Some(clamp) => clamp < asked && raise.raised_to == clamp,
    })),
))]
pub(super) fn raise_fits(asked: u64, raise: Raise) -> bool {
    raise.requested == asked && match raise.clamp {
        None => raise.raised_to == asked,
        Some(clamp) => clamp < asked && raise.raised_to == clamp,
    }
}

/// What a page of a feed does to the cursor of its reader.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) enum Progress {
    Stays,
    Advances,
    /// The page ends before the cursor. It is not delivered.
    Regresses,
}

/// `after` is the position of the cursor and `through` the one that the page ends at. `reach` stands the end of the page to the
/// cursor within one commit, and `same_event` says that both end at the same event of it, or both at its end.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Stays <==> through == after && same_event,
    out is Advances <==> !(through == after && same_event) && covered(through, after, reach),
))]
pub(super) fn progress(after: u64, through: u64, reach: Reach, same_event: bool) -> Progress {
    if through == after && same_event { return Progress::Stays; }
    if super::acknowledge_step::covers(through, after, reach) { Progress::Advances } else { Progress::Regresses }
}

/// Whether a feed with an end is complete: its page advanced to that end and stops within no commit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (progress is Advances && end == Some(through) && whole_commit),
))]
pub(super) fn completes(progress: Progress, end: Option<u64>, through: u64, whole_commit: bool) -> bool {
    match (progress, end) {
        (Progress::Advances, Some(end)) => end == through && whole_commit,
        _ => false,
    }
}

/// Whether a floor rose. `previous` is absent for a writer that the earlier answer did not list: it opens at the floor in
/// force, and that is no raise.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (previous is Some && next > previous->0)))]
pub(super) fn rose(previous: Option<u64>, next: u64) -> bool {
    match previous {
        Some(previous) => next > previous,
        None => false,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_page_that_ends_within_the_commit_a_reader_finished_goes_back() {
        assert_eq!(progress(7, 7, Reach::Part, false), Progress::Regresses);
        assert_eq!(progress(7, 7, Reach::Whole, false), Progress::Advances);
        assert_eq!(progress(7, 8, Reach::Part, false), Progress::Advances);
        assert_eq!(progress(7, 7, Reach::Reaches, true), Progress::Stays);
    }

    #[test]
    fn a_clamp_at_the_asked_floor_is_no_clamp() {
        assert!(!raise_fits(9, Raise { requested: 9, raised_to: 9, clamp: Some(9) }));
        assert!(raise_fits(9, Raise { requested: 9, raised_to: 4, clamp: Some(4) }));
    }
}
