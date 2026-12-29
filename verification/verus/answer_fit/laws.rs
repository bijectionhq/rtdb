use vstd::prelude::*;

use crate::acknowledge_step::{covered, event_reach, Reach};
use crate::admission_step::{Raise, raise_fits};
use crate::answer_step::{completes, proceed, progress, restore_meets, rose, Met, Next};

verus! {

/// Keeping a commit in an erased answer requires the same position and time as a recorded refusal.
pub(crate) fn retained_commit_is_recorded(position: Option<u64>, timed: bool, frame: bool, sealed: bool) {
    let fits = crate::answer_step::erased_evidence(position, timed, frame, sealed, true);
    let recorded = crate::answer_step::outcome_position(position, timed, true);
    assert(fits == (recorded && frame && sealed));
}

/// At one commit, compare the page's last event with the reader's before deciding to deliver.
pub(crate) fn events_decide_progress_at_one_commit(position: u64, earlier: bool) {
    let repeated = progress(position, position, event_reach(Some(Some(false))), true);
    assert(repeated is Stays);
    let event = progress(position, position, event_reach(Some(Some(earlier))), false);
    assert((event is Regresses) == earlier);
    assert((event is Advances) == !earlier);
    let partial = progress(position, position, event_reach(Some(None)), false);
    assert(partial is Regresses);
    let finished = progress(position, position, event_reach(None), false);
    assert(finished is Advances);
}

/// Two whole pages have equal event markers even when they end at different commits.
pub(crate) fn whole_pages_follow_commit_order(after: u64, through: u64) {
    let moved = progress(after, through, event_reach(None), true);
    assert((moved is Stays) == (through == after));
    assert((moved is Regresses) == (through < after));
    assert((moved is Advances) == (through > after));
}

/// Finishing a partial commit settles the feed at its requested end.
/// Before that end, a pending invalidation still needs a read.
pub(crate) fn finishing_a_commit_settles_the_page(
    held: Next, position: u64, end: Option<u64>, draining: bool,
)
    requires !(held is End),
{
    let moved = progress(position, position, event_reach(None), false);
    let next = proceed(held, Met::Page {
        progress: moved, end, through: position, whole_commit: true, draining,
    });
    assert((next is End) == (end == Some(position)));
    assert((next is ReadOn) == (end != Some(position) && draining));
    assert((next is Wait) == (end != Some(position) && !draining));
}

/// A page that moves a cursor covers it, so what a reader held is never delivered again as new.
pub(crate) fn a_delivered_page_never_goes_back(after: u64, through: u64, reach: Reach, same_event: bool)
    requires !covered(through, after, reach),
{
    let out = progress(after, through, reach, same_event);
    assert(!(out is Advances));
}

/// A feed with an end closes on a page that its reader got, and never within a commit.
pub(crate) fn a_feed_closes_on_a_delivered_page(after: u64, through: u64, reach: Reach, whole_commit: bool) {
    let stays = progress(after, after, reach, true);
    let closed = completes(stays, Some(after), after, whole_commit);
    assert(!closed);
    let moved = progress(after, through, reach, false);
    let within = completes(moved, Some(through), through, false);
    assert(!within);
}

/// A raise never goes above what was asked for.
pub(crate) fn a_raise_ends_at_or_below_the_asked_floor(asked: u64, raise: Raise, floor: u64) {
    if raise_fits(asked, raise, floor) {
        assert(raise.raised_to <= asked && raise.raised_to <= floor);
    }
}

/// A restore undid something, and what the reader holds stands in the history it kept.
pub(crate) fn a_restore_that_meets_a_cursor_undid_what_follows_it(cap: u64, at: u64, after: u64) {
    if restore_meets(cap, at, after) {
        assert(cap < at && cap <= after);
    }
}

/// A floor that a fork lowered, and the floor of a new writer, are no raise.
pub(crate) fn a_new_writer_raises_nothing(floor: u64) {
    let new = rose(None, floor);
    let same = rose(Some(floor), floor);
    assert(!new && !same);
}

/// A read that was owed is made, whatever a floor does before it. Only its own answer lets the feed wait.
pub(crate) fn an_owed_read_is_made(held: Next, judges: bool)
    requires !(held is End),
{
    let owed = proceed(held, Met::WriterAdvanced);
    let after_a_floor = proceed(owed, Met::FloorRose { judges });
    assert(after_a_floor is ReadOn);
    let answered = proceed(after_a_floor, Met::Nothing);
    assert(answered is Wait);
}

/// A page that ends within a commit is followed by the rest of it, also at the end of the feed.
pub(crate) fn a_commit_is_told_to_its_end(held: Next, after: u64, through: u64, end: Option<u64>, draining: bool)
    requires !(held is End), after < through,
{
    let moved = progress(after, through, Reach::Part, false);
    let next = proceed(held, Met::Page { progress: moved, end, through, whole_commit: false, draining });
    assert(next is ReadOn);
}

}
