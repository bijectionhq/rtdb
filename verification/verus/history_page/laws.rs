// What a reader of a page relies on.

use vstd::prelude::*;

use crate::page_step::*;

verus! {

/// Checking the first frame of a nonempty genesis page and opening the page select the same position.
fn the_opening_is_the_first_boundary(at: u64, through: u64, base: u64, same_segment: bool, starts_chain: bool)
    requires 0 < at < through,
{
    let accepted = opens_at(base, at + 1, same_segment, starts_chain);
    let asked = ends(true, at, through);
    assert(accepted ==> asked.first == Some(base) && same_segment && starts_chain);
}

/// HISTORY-PAGE-1: two batches that are taken one after the other leave nothing out between them and move the reader on.
fn nothing_is_left_out(at: u64, first: (u64, u64), second: (u64, u64)) {
    if let Some(middle) = follows(at, true, first.0, first.1) {
        if let Some(end) = follows(middle, true, second.0, second.1) {
            assert(first.0 == at && second.0 == first.1 && end == second.1);
            assert(at < middle < end);
        }
    }
}

/// HISTORY-PAGE-2: the end of every page that has a frame is asked, wherever the page begins.
fn the_end_is_always_asked(by_genesis: bool, at: u64, through: u64)
    requires through > 0,
{
    let asked = ends(by_genesis, at, through);
    assert(asked.first == Some(through) || asked.last == Some(through));
}

/// HISTORY-PAGE-3: a reader that goes on below the floor is not told that its marker is unknown, so it hears of the floor.
fn a_marker_below_the_floor_is_taken(marker: u64, floor: u64, last: Option<u64>)
    requires 0 < marker < floor,
{
    let start = begin(Some(marker), floor, last);
    assert(start == Begin::At(marker));
}

}
