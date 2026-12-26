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

/// What a page of a feed does to the cursor of its reader.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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

/// What a feed does after a step of its loop.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Next {
    /// A page read is owed.
    ReadOn,
    /// Nothing is owed until the writer goes on or an interest is registered.
    Wait,
    End,
}

/// What a step of a feed's loop met.
#[derive(Clone, Copy)]
pub(super) enum Met {
    Registered,
    WriterAdvanced,
    /// The retained floor rose. `judges` says that a witness has to be judged again for it.
    FloorRose { judges: bool },
    /// Interests or their authority ended, and the page that would have told them was not delivered.
    InterestsEnded,
    /// A read found nothing to deliver.
    Nothing,
    /// A page moved the cursor by `progress` and ends at `through`. `draining` says that an invalidation still waits for a
    /// later position.
    Page { progress: Progress, end: Option<u64>, through: u64, whole_commit: bool, draining: bool },
}

#[cfg(verus_keep_ghost)]
verus! {

/// More may stand ready for the reader, and no advance of the writer would tell of it.
pub(super) open spec fn owes_a_read(met: Met) -> bool {
    match met {
        Met::Registered | Met::WriterAdvanced | Met::InterestsEnded => true,
        Met::FloorRose { judges } => judges,
        Met::Nothing => false,
        Met::Page { progress, whole_commit, draining, .. } => progress is Advances && (!whole_commit || draining),
    }
}

pub(super) open spec fn closes(met: Met) -> bool {
    met matches Met::Page { progress, end, through, whole_commit, .. } && progress is Advances && end == Some(through) && whole_commit
}

/// Only a read settles what was owed before it.
pub(super) open spec fn is_read(met: Met) -> bool { met is Nothing || met is Page }

}

/// The feed never waits while a read is owed: it would sleep until the next commit, with a change ready for its reader.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires !(held is End),
    ensures
        out is End <==> closes(met),
        out is Wait ==> !owes_a_read(met) && (held is Wait || is_read(met)),
        out is ReadOn ==> owes_a_read(met) || (held is ReadOn && !is_read(met)),
))]
pub(super) fn proceed(held: Next, met: Met) -> Next {
    match met {
        Met::Registered | Met::WriterAdvanced | Met::InterestsEnded => Next::ReadOn,
        Met::FloorRose { judges } => if judges { Next::ReadOn } else { held },
        Met::Nothing => Next::Wait,
        Met::Page { progress, end, through, whole_commit, draining } => {
            if completes(progress, end, through, whole_commit) { return Next::End; }
            match progress {
                Progress::Advances => if !whole_commit || draining { Next::ReadOn } else { Next::Wait },
                Progress::Stays | Progress::Regresses => Next::Wait,
            }
        }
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

/// Fields of an Applied reply other than the committed cut and the fence register.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct FenceExtras {
    pub digest: usize,
    pub sealed: bool,
    pub frame: bool,
    pub decision: bool,
    pub commit: bool,
    pub admission: bool,
    pub replayed: bool,
    pub alternative: bool,
    pub adds: usize,
    pub condition_adds: usize,
    pub deadlines: usize,
    pub cancelled: usize,
    pub erasures: usize,
    pub denials: usize,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> e.digest == 0 && !(e.sealed || e.frame || e.decision || e.commit)
        && !(e.admission || e.replayed || e.alternative)
        && e.adds + e.condition_adds + e.deadlines + e.cancelled + e.erasures + e.denials == 0,
))]
pub(super) fn fence_only(e: FenceExtras) -> bool {
    e.digest == 0 && !e.sealed && !e.frame && !e.decision && !e.commit
        && !e.admission && !e.replayed && !e.alternative
        && e.adds == 0 && e.condition_adds == 0 && e.deadlines == 0
        && e.cancelled == 0 && e.erasures == 0 && e.denials == 0
}

/// A recorded outcome is never genesis. An erased outcome can omit the time only with the proof.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> position is Some && position->0 > 0 && timed == proved,
))]
pub(super) fn outcome_position(position: Option<u64>, timed: bool, proved: bool) -> bool {
    match position {
        Some(at) => at > 0 && timed == proved,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> position is Some && position->0 > 0
        && ((frame && sealed && timed) || (!frame && !sealed && !timed && !commit)),
))]
pub(super) fn erased_evidence(position: Option<u64>, timed: bool, frame: bool, sealed: bool, commit: bool) -> bool {
    outcome_position(position, timed, frame) && sealed == frame && (!commit || frame)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn erased_evidence_is_whole_or_absent_at_a_positive_position() {
        for position in [None, Some(0), Some(1), Some(u64::MAX)] {
            for bits in 0..16 {
                let fits = erased_evidence(position, bits & 1 != 0, bits & 2 != 0, bits & 4 != 0, bits & 8 != 0);
                assert_eq!(fits, position > Some(0) && matches!(bits, 0 | 7 | 15));
            }
        }
    }

    #[test]
    fn a_feed_waits_only_when_nothing_is_owed() {
        let page = |progress, whole_commit, draining| Met::Page { progress, end: Some(9), through: 8, whole_commit, draining };
        for held in [Next::ReadOn, Next::Wait] {
            for met in [Met::Registered, Met::WriterAdvanced, Met::InterestsEnded, Met::FloorRose { judges: true },
                page(Progress::Advances, false, false), page(Progress::Advances, true, true)] {
                assert_eq!(proceed(held, met), Next::ReadOn);
            }
            for met in [Met::Nothing, page(Progress::Advances, true, false), page(Progress::Stays, false, true)] {
                assert_eq!(proceed(held, met), Next::Wait);
            }
            assert_eq!(proceed(held, Met::FloorRose { judges: false }), held, "a floor settles no read");
            let last = Met::Page { progress: Progress::Advances, end: Some(8), through: 8, whole_commit: true, draining: true };
            assert_eq!(proceed(held, last), Next::End);
        }
    }

    #[test]
    fn a_page_that_ends_within_the_commit_a_reader_finished_goes_back() {
        assert_eq!(progress(7, 7, Reach::Part, false), Progress::Regresses);
        assert_eq!(progress(7, 7, Reach::Whole, false), Progress::Advances);
        assert_eq!(progress(7, 8, Reach::Part, false), Progress::Advances);
        assert_eq!(progress(7, 7, Reach::Reaches, true), Progress::Stays);
    }
}
