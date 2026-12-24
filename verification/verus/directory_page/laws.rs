use vstd::prelude::*;

use crate::page_step::{beyond_terminal, history_goes_on, history_opens, resumes, room, sealed_cut, PENDING_CURSOR, PENDING_WATERMARK};

verus! {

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
