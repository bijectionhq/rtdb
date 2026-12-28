//! Which places of an Arrow array a row, a run or a leg names.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The first number behind the greater of `most` and the id. An id below zero names no leg.
pub open spec fn behind(most: usize, id: i8) -> int {
    if id >= most { id + 1 } else { most as int }
}

}

/// The offsets that the rows from `start` to `end` need among `count` offsets, where each row has the next offset as its end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> end < count && start <= end + 1,
        out matches Some(place) ==> place.0 == start && place.1 == end + 1,
))]
pub(crate) fn offsets_of(start: usize, end: usize, count: usize) -> Option<(usize, usize)> {
    if end >= count || start > end + 1 { None } else { Some((start, end + 1)) }
}

/// The width of a row, or none where it is below zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is None <==> width < 0, out matches Some(bytes) ==> bytes == width,
))]
pub(crate) fn width_of(width: i32) -> Option<usize> {
    if width < 0 { None } else { Some(width as usize) }
}

/// How many ids lie at or below the greatest one, where `most` was that before `id` was seen.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == behind(most, id), out >= most, id >= 0 ==> id < out))]
pub(crate) fn count_through(most: usize, id: i8) -> usize {
    if id >= 0 && id as usize >= most { id as usize + 1 } else { most }
}

/// The place of an id among `count` places that begin at zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> 0 <= id < count, out matches Some(place) ==> place == id,
))]
pub(crate) fn place_of(id: i8, count: usize) -> Option<usize> {
    if id >= 0 && (id as usize) < count { Some(id as usize) } else { None }
}

/// Whether rows that end at `end` lie among `rows` rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> end <= rows))]
pub(crate) fn lies_within(end: usize, rows: usize) -> bool {
    end <= rows
}

/// The rows of a slice as rows of the whole column, of which the slice skips `offset`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> offset + start <= usize::MAX && offset + end <= usize::MAX,
        out matches Some(rows) ==> rows.0 == offset + start && rows.1 == offset + end,
))]
pub(crate) fn shifted(offset: usize, start: usize, end: usize) -> Option<(usize, usize)> {
    match (offset.checked_add(start), offset.checked_add(end)) {
        (Some(start), Some(end)) => Some((start, end)),
        _ => None,
    }
}

/// The end of the one row at `row`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is None <==> row == usize::MAX, out matches Some(end) ==> end == row + 1,
))]
pub(crate) fn end_of_row(row: usize) -> Option<usize> {
    if row < usize::MAX { Some(row + 1) } else { None }
}

/// The type that a union or a run-end type states for a cell in it. A leg speaks only for a cell in a leg, and the value
/// of the runs only for one in a run. `None` where the type states nothing, so the field of the cell does.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    in_leg ==> out == leg,
    !in_leg ==> out == run,
))]
pub(crate) fn stated_type<T>(run: Option<T>, leg: Option<T>, in_leg: bool) -> Option<T> {
    if in_leg { leg } else { run }
}
