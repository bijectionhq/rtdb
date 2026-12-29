// What a reader of a page relies on.

use vstd::prelude::*;

use crate::page_step::*;

verus! {

/// HISTORY-PAGE-1: two packets that are taken one after the other leave nothing out between them and move the reader on. Each
/// packet is given by its first and its last position.
fn nothing_is_left_out(at: u64, one: (u64, u64), other: (u64, u64))
    requires one.0 <= one.1, other.0 <= other.1,
{
    if follows(at, one.0) && follows(one.1, other.0) {
        assert(one.0 == at + 1 && other.0 == one.1 + 1);
        assert(at < one.1 < other.1);
    }
}

/// HISTORY-PAGE-2: the end of every page that has a frame is asked, wherever the page begins.
fn the_end_is_always_asked(at: u64, through: u64)
    requires through > 0,
{
    let asked = ends(at, through);
    assert(asked.last == Some(through));
}

/// HISTORY-PAGE-3: a reader that goes on below the floor is not told that its marker is unknown, so it hears of the floor.
fn a_marker_below_the_floor_is_taken(marker: u64, floor: u64, last: Option<u64>)
    requires 0 < marker < floor,
{
    let start = begin(Some(marker), floor, last);
    assert(start == Begin::At(marker));
}

}
