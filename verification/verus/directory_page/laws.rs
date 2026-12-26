use vstd::prelude::*;

use crate::page_step::{beyond_terminal, history_goes_on, history_opens, resumes, room, sealed_cut, PENDING_CURSOR, PENDING_WATERMARK};
use crate::page_step::{HistoryQuestion, restored_cuts, unsealable_anchor};
use crate::page_step::{deadline_progress, may_advance_home, same_reader, snapshot_allowed};

verus! {

pub(crate) fn a_scoped_read_neither_spans_all_places_nor_discloses_the_cut(position: u64, time: Option<i64>) {
    let every = snapshot_allowed(false, true);
    let through = deadline_progress(false, position, time);
    assert(!every && through is None);
}

pub(crate) fn a_moved_or_rescoped_reader_never_confirms(pool: bool, scope: bool) {
    let replaced = same_reader(false, pool, scope);
    let current = same_reader(true, pool, scope);
    assert(!replaced);
    assert(current <==> pool && scope);
}

pub(crate) fn distinct_owners_cannot_both_request_home_time(hint: u32, a: u32, b: u32)
    requires a != b,
{
    let first = may_advance_home(Some(hint), a);
    let second = may_advance_home(Some(hint), b);
    assert(!(first && second));
}

/// Only a seal request can carry an instant into its unsealable answer.
pub(crate) fn a_history_refusal_preserves_the_named_cut(position: u64, time_micros: Option<i64>) {
    let seals = unsealable_anchor(HistoryQuestion::Seals { through: position, time_micros });
    let marker = unsealable_anchor(HistoryQuestion::Restores { from_marker: Some(position) });
    let latest = unsealable_anchor(HistoryQuestion::Restores { from_marker: None });
    let floors = unsealable_anchor(HistoryQuestion::Floors);
    assert(seals == Some((position, time_micros)));
    assert(marker == Some((position, None::<i64>)));
    assert(latest is None && floors is None);
    assert((marker == seals) <==> (time_micros is None));
}

pub(crate) fn the_restore_cap_precedes_the_marker(marker: u64, cap: u64, time: Option<i64>)
    requires cap < marker,
{
    let (restored, previous) = restored_cuts(marker, cap, time);
    assert(previous.0 < restored.0 && previous.1 == restored.1);
}

/// A range whose bounds pass asks for no cut above the terminal one, so a read of either bound finds it sealed.
pub(crate) fn both_bounds_of_a_range_are_sealed(after: u64, through: u64, floor: u64, terminal: u64) {
    if beyond_terminal(after, Some(through), terminal).is_none() {
        let from = sealed_cut(after, floor, terminal);
        let to = sealed_cut(through, floor, terminal);
        assert(!(from is Unsealable) && !(to is Unsealable));
    }
}

/// An item that waits is taken by the next page, unless no page can carry it and the caller is told.
pub(crate) fn an_item_that_waits_opens_the_next_page(held: usize, grown: usize, alone: usize, target: usize, transport: usize)
    requires alone <= transport,
{
    let _ = room(false, held, grown, target, transport);
    let next = room(true, 0, alone, target, transport);
    assert(next is Takes);
}

/// The history that a page leaves open is one that its last seal opens again.
pub(crate) fn a_page_ends_where_the_next_opens(last: u64, through: u64) {
    if history_goes_on(Some(last), through) {
        let opens = history_opens(Some(last), through, true, true);
        assert(opens);
    }
}

/// No token serves both as a continuation and as a watermark.
pub(crate) fn a_token_has_one_use(tag: Option<u8>) {
    let cursor = resumes(tag, true);
    let watermark = resumes(tag, false);
    assert(PENDING_CURSOR != PENDING_WATERMARK);
    assert(!(cursor is Cursor && watermark is Watermark));
}

}
