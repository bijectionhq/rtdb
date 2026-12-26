// What a chain of feed pages gives its reader, whatever the store holds. `adapter_changes` calls the functions named here.
use crate::changes::{WriterChangeCursor, is_within};
use crate::coord::Version;
use crate::noted_erases::{NotedErase, note};
use crate::opening::{Cursor, Opening, floor_of, last_passed, shows};
use crate::page_span::{due, end_of, is_after, is_due, reached, scan_start};
use crate::page_start::PageStart;
use std::collections::BTreeMap;
use vstd::prelude::*;
use vstd::std_specs::btree::btree_map_inv;

verus! {

fn an_unchanged_presentation_cannot_hide_a_new_declaration(
    old: u64, new: u64, dropped: bool, gone: bool, same_visibility: bool,
) {
    let same = crate::page_span::same_declaration(Some((old, dropped)), Some((new, gone)), same_visibility);
    let told = crate::page_span::schema_touch(Some(same));
    assert(!told <==> old == new && dropped == gone && same_visibility);
}

fn a_schema_event_between_whole_commits(after: u64, through: u64, at: Version, receipt: [u8; 32]) {
    let start = WriterChangeCursor::commit(Version(after));
    let end = WriterChangeCursor::commit(Version(through));
    let event = crate::page_span::schema_receipt(start, end, at, receipt);
    assert(event is Some <==> after < at.0 && at.0 <= through);
}

/// Intersecting the page with two generation boundaries is independent of index iteration order.
fn drops_commute(start: PageStart, a: u64, b: u64, end: u64) {
    let left = crate::page_span::generation_end(start, a, a, end);
    let right = crate::page_span::generation_end(start, b, b, end);
    let ab = crate::page_span::generation_end(start, b, b, left);
    let ba = crate::page_span::generation_end(start, a, a, right);
    assert(ab == ba);
    assert(ab <= left && ab <= right);
}

fn a_drop_remains_visible_without_a_registered_definition(dropped: Option<bool>) {
    let known = crate::page_span::known_without_definition(dropped);
    let missing = crate::page_span::schema_touch(None);
    assert(known <==> dropped == Some(true));
    assert(missing);
}

/// Two pages that follow each other: no event lies on neither, and both hold only the receipt that the cursor names.
fn no_event_falls_between_two_pages(middle: WriterChangeCursor, at: Version, receipt: &[u8; 32]) {
    let first = reached(middle, at, receipt);
    let second = due(middle, at, receipt);
    proof {
        if let Some(taken) = middle.taken() { crate::lex::order(taken@, receipt@); }
    }
    assert(first || second);
    assert(first && second ==> at.0 == middle.stands_in().0 && middle.taken() is Some && middle.taken()->0@ == receipt@);
}

/// A page that names no last event holds the whole commit that it ends with, and the next page none of it.
fn a_page_without_a_last_event_takes_its_commit_whole(through: u64, at: Version, receipt: &[u8; 32]) {
    let end = end_of(through, None);
    let (first, second) = (reached(end, at, receipt), due(end, at, receipt));
    assert(first == (at.0 <= through));
    assert(second == !first);
}

/// A lane whose scan starts anew passes over no event that the page owes and the lane has not settled.
fn a_lane_scan_leaves_no_event_out(page: WriterChangeCursor, lane: WriterChangeCursor, at: Version, receipt: &[u8; 32])
    requires is_due(page, at, receipt@), is_after(lane, at, receipt@),
{
    let from = scan_start(page, lane);
    assert(crate::page_span::is_scanned(from, at, receipt@));
    proof {
        if let Some(taken) = from.0.taken() { crate::lex::order(taken@, receipt@); }
    }
    assert(is_due(from.0, at, receipt@));
}

/// A page opens only where each history that it reads is whole after its cursor.
fn an_open_page_reads_whole_histories(
    start: PageStart, seen: u64, least: u64, series: Option<u64>, owner: u64, home: u64, named: Option<u64>,
    shown: Option<u64>, restore: Option<(u64, u8)>, opened: Option<u64>,
) {
    let floor = floor_of(least, series, owner, home, named);
    let opening = Cursor { start, opened, seen, floor, named, shown, restore }.opening();
    assert(opening is Open ==> {
        &&& least <= start.after && owner <= start.after && home <= start.after
        &&& (series matches Some(at) ==> at <= start.after)
        &&& (named matches Some(at) ==> at <= start.after && !(start.inside && at == start.after))
        &&& shown is None
    });
}

/// A restore that undid the cursor is always told, unless the history before it is gone or no change tells of its copies.
fn a_restore_is_never_passed_over(cursor: Cursor<u8>)
    requires cursor.is_undone(),
{
    let ghost given = cursor;
    let opening = cursor.opening();
    assert(!(opening is Open) && !(opening is Ahead));
    assert(!given.is_behind() && !given.is_unread() && given.shown is None ==> opening is Restored);
}

/// Where the time floor has passed a version that the page would show, the feed says so.
fn a_passed_version_ends_the_feed(start: PageStart, first: u64, head: u64, seen: u64, at: u64)
    requires at < first, is_within(at, start.after, seen, start.inside),
{
    let last = last_passed(Some(first), head);
    let shown = shows(start, last, seen);
    assert(is_within(at, start.after, last, start.inside));
    assert(shown);
}

/// Each erase of a page is told of, whatever other erases stand at its version.
fn no_erase_is_overwritten(notes: &mut BTreeMap<u64, NotedErase>, at: u64, one: NotedErase, then: u64, other: NotedErase)
    requires btree_map_inv(old(notes)),
{
    note(notes, at, one);
    note(notes, then, other);
    assert(notes@.contains_key(at) && notes@.contains_key(then));
    assert(one.repair ==> notes@[at].repair);
    assert(one.line is Inherited ==> notes@[at].line is Inherited);
    assert(other.line is Inherited ==> notes@[then].line is Inherited);
}

}
