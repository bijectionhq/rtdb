// Why a feed ends, and that no reader of every row stays at an end for ever.
use crate::delivery::is_within;
use crate::erase_marks::EraseMarks;
use crate::erase_notice::{EraseNotice, ErasedRow, erase_notice};
use crate::feed_end::{FeedEnd, WhyEnded, feed_end, cannot_hold, holds_nothing_of, lies_below};
use crate::past_restore::{IntervalErase, IntervalErases, PastRestore, goes_untold};
use vstd::prelude::*;

verus! {

/// Only a cursor below the readable floor is told that history is gone, and the floor that it is told is that one. So an erase
/// never passes for a lost history, and a head never for a floor.
pub fn lost_history_is_said_only_below_the_floor(whole: bool, after: u64, inside: bool, head: u64, why: WhyEnded) {
    let end = feed_end(whole, after, inside, head, why);
    if let FeedEnd::Retired { floor } = end {
        assert(why == WhyEnded::Unread { readable: floor });
        assert(lies_below(after, inside, floor));
    }
}

/// A reader of labels gets the same end at the same position, whatever the cause.
pub fn a_reader_of_labels_cannot_tell_the_causes(after: u64, inside: bool, head: u64, one: WhyEnded, other: WhyEnded) {
    let first = feed_end(false, after, inside, head, one);
    let second = feed_end(false, after, inside, head, other);
    assert(first == second);
}

/// A reader whose feed an erase ended opens again at a whole commit, `again`, and holds nothing. No erase up to the head that the
/// end named ends the new feed, whatever the row and whether or not the feed can name it.
pub fn who_opens_again_empty_passes_every_erase_up_to_the_cut(
    after: u64, inside: bool, head: u64, again: u64, at: u64, reads: bool, may_read: bool, named: bool,
)
    requires at <= head,
{
    let cut = feed_end(true, after, inside, head, WhyEnded::Erased);
    let starts_empty = holds_nothing_of(again, false, Some(cut.at()), at);
    let notice = erase_notice(ErasedRow { reads, may_read, starts_empty, named });
    assert(!(notice is End));
}

/// So where an erase ends the new feed as well, it came after the first end, and the second end names a later head. On a head
/// that stands a feed is cut at most once.
pub fn a_further_cut_lies_above_the_first(
    after: u64, inside: bool, head: u64, again: u64, later: u64, at: u64, reads: bool, may_read: bool, named: bool,
)
    requires at <= later,
{
    let first = feed_end(true, after, inside, head, WhyEnded::Erased);
    let starts_empty = holds_nothing_of(again, false, Some(first.at()), at);
    let notice = erase_notice(ErasedRow { reads, may_read, starts_empty, named });
    if let EraseNotice::End = notice {
        let second = feed_end(true, again, false, later, WhyEnded::Erased);
        assert(second.position() > first.position());
    }
}

/// The one erase that an empty opening does not pass is an edit of a series that lost its name: an earlier page of the same feed
/// can have given the sample that it replaced. It ends the feed of a reader of labels alone, who is never told of a cut. A
/// reader of every row is shown the edit.
pub fn an_edit_without_a_name_cuts_no_reader_of_every_row(starts_empty: bool) {
    let notice = erase_notice(ErasedRow { reads: true, may_read: false, starts_empty, named: true });
    assert(notice is Show);
}

/// Whoever reads again where the end says does not meet the same end at the same cursor.
pub fn each_end_lies_after_the_cursor(whole: bool, after: u64, inside: bool, head: u64, why: WhyEnded)
    requires after < u64::MAX,
{
    let end = feed_end(whole, after, inside, head, why);
    assert(end.position() >= after);
    assert(!inside ==> end.position() > after);
}

/// **A page that gives its edits and does not end tells a reader of rows that no erase lies in its window.** `erase` is any erase
/// in the window that took a sample he may hold, also where a later one is marked above the page.
pub fn a_page_over_an_erase_that_its_reader_may_hold_ends(
    marks: &EraseMarks, after: u64, inside: bool, through: u64, opened: Option<u64>, erase: u64, reads: bool, may_read: bool,
)
    requires
        marks.sound(), marks.covers(erase as int), is_within(erase, after, through, inside),
        !cannot_hold(after, inside, opened, erase), reads || may_read,
{
    let found = marks.newest_within(after, inside, through);
    assert(found matches Some(at) && erase <= at);
    if let Some(at) = found {
        let starts_empty = holds_nothing_of(after, inside, opened, at);
        let notice = erase_notice(ErasedRow { reads, may_read, starts_empty, named: false });
        assert(notice is End);
    }
}

/// A later erase and a floor leave the mark of each erase at or above the floor.
pub fn an_older_mark_stays_until_the_floor_passes_it(marks: &EraseMarks, later: u64, floor: u64, erase: u64)
    requires marks.sound(), marks.covers(erase as int), floor <= erase,
{
    let more = marks.recorded(later);
    let left = more.kept(floor, u64::MAX);
    assert(more.covers(erase as int));
    assert(left matches Some(kept) && kept.covers(erase as int));
}

/// No mark lies in the interval that a restore undid, and an erase lies above the restore. A reader at the cap gets the marker
/// of the restore, and the feed that goes on after it ends at the erase.
pub fn an_erase_above_a_restore_leaves_the_marker_and_ends_the_feed_after_it(
    marks: &EraseMarks, cap: u64, marker: u64, erase: u64, through: u64, reads: bool, may_read: bool,
)
    requires
        marks.sound(), marks.covers(erase as int), cap < marker < erase <= through, reads || may_read,
        forall|at: u64| #[trigger] is_within(at, cap, marker, false) ==> !marks.covers(at as int),
{
    let undone = marks.newest_within(cap, false, marker);
    assert(undone is None);
    let whole = IntervalErases::whole(cap, marker, Vec::new());
    let past = PastRestore::new(false, &whole);
    assert(past is Some);
    let reached = marks.newest_within(marker, false, through);
    assert(is_within(erase, marker, through, false));
    let notice = erase_notice(ErasedRow { reads, may_read, starts_empty: false, named: false });
    assert(reached is Some && notice is End);
}

/// An erase in the interval that a restore undid keeps the marker from a reader at the cap who may hold the sample, whatever
/// erases came after the restore, and whether or not the feed names rows.
pub fn an_erase_in_the_undone_interval_keeps_the_marker(
    marks: &EraseMarks, cap: u64, marker: u64, erase: u64, reads: bool, may_read: bool,
)
    requires marks.sound(), marks.covers(erase as int), cap < erase <= marker, reads || may_read,
{
    let undone = marks.newest_within(cap, false, marker);
    assert(is_within(erase, cap, marker, false));
    assert(undone matches Some(at) && erase <= at);
    if let Some(at) = undone {
        let erased = IntervalErase { at: if at < marker { at } else { marker }, reads, may_read };
        let mut erases = Vec::new();
        erases.push(erased);
        let ghost listed = erases@;
        let whole = IntervalErases::whole(cap, marker, erases);
        let past = PastRestore::new(false, &whole);
        assert(listed.len() == 1 && listed[0] == erased);
        assert(goes_untold(whole.list()[0], cap, marker, false));
        assert(past is None);
    }
}

}
