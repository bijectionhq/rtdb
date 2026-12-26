//! Where a timeline segment stands beside an instant, a range and its neighbour, and which stored fields are refused.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How the end of one segment stands to the start of the next.
#[derive(Clone, Copy)]
pub(super) enum Seam {
    /// The next segment starts before this one ends.
    Crossed,
    /// One ends where the other starts.
    Shared,
    Apart,
}

#[cfg(verus_keep_ghost)]
verus! {
/// Whether a half-open segment has ended at `at`. One without an end never does.
pub open spec fn ended(end: Option<i64>, at: i64) -> bool {
    match end { Some(end) => end <= at, None => false }
}

pub open spec fn holds(first: i64, last: Option<i64>, at: i64) -> bool {
    first <= at && !ended(last, at)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> ended(end, at),
))]
pub(super) fn has_ended(end: Option<i64>, at: i64) -> bool {
    match end { Some(end) => end <= at, None => false }
}

/// Whether `start` stands before the end `to`, as the start of every segment does before its own end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !ended(to, start),
))]
pub(super) fn starts_before(start: i64, to: Option<i64>) -> bool {
    match to { Some(end) => start < end, None => true }
}

/// Whether a block of `count` segments from `first` to `last` may hold an instant.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (count > 0 && holds(first, last, at)),
))]
pub(super) fn may_contain(count: u32, first: i64, last: Option<i64>, at: i64) -> bool {
    count != 0 && at >= first && !has_ended(last, at)
}

/// Whether a block of `count` segments from `first` to `last` may meet a range. An empty range meets nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (count > 0 && !ended(to, from) && !ended(to, first) && !ended(last, from)),
))]
pub(super) fn may_overlap(count: u32, first: i64, last: Option<i64>, from: i64, to: Option<i64>) -> bool {
    count != 0 && starts_before(from, to) && starts_before(first, to) && !has_ended(last, from)
}

/// Whether the segment before an edit ends where the edit starts.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (before is Some && before->Some_0 == Some(from)),
))]
pub(super) fn touches_before(before: Option<Option<i64>>, from: i64) -> bool {
    match before { Some(Some(end)) => end == from, Some(None) | None => false }
}

/// Whether the segment after an edit starts where the edit ends.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (to is Some && next == to),
))]
pub(super) fn touches_after(next: Option<i64>, to: Option<i64>) -> bool {
    match (next, to) { (Some(start), Some(end)) => start == end, (None, _) | (_, None) => false }
}

/// Whether the segments that an edit leaves can be counted in the header.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires dropped <= held,
    ensures out <==> (held as int - dropped as int + added as int <= 0xffff_ffff),
))]
pub(super) fn is_countable(held: usize, dropped: usize, added: usize) -> bool {
    let kept = (held - dropped) as u64;
    let added = added as u64;
    kept <= 0xffff_ffff && added <= 0xffff_ffff - kept
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        end is Some && end->Some_0 < from ==> out is Apart,
        end == Some(from) ==> out is Shared,
        !ended(end, from) ==> out is Crossed,
))]
pub(super) fn seam(end: Option<i64>, from: i64) -> Seam {
    match end {
        Some(end) => if end < from { Seam::Apart } else if end == from { Seam::Shared } else { Seam::Crossed },
        None => Seam::Crossed,
    }
}

/// Whether the last segment that a mask names is one of `rows`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (last is None || (last->Some_0 as int) < rows as int),
))]
pub(super) fn mask_within(last: Option<u32>, rows: usize) -> bool {
    match last { Some(last) => (last as usize) < rows, None => true }
}

/// The word that stores an end. A segment without one stores zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures to is Some ==> to == Some(out), to is None ==> out == 0,
))]
pub(super) fn stored_end(to: Option<i64>) -> i64 {
    match to { Some(end) => end, None => 0 }
}

/// The header flag of a block whose last segment has no end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <= 1, out == 1 <==> last is None,
))]
pub(super) fn open_flag(last: Option<i64>) -> u32 {
    match last { Some(_) => 0, None => 1 }
}

/// The end that a stored word says. `None` for a word beside the zero of a segment without an end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !open ==> out == Some(Some(raw)),
        open && raw == 0 ==> (out is Some && out->Some_0 is None),
        open && raw != 0 ==> out is None,
))]
pub(super) fn read_end(raw: i64, open: bool) -> Option<Option<i64>> {
    if !open { Some(Some(raw)) } else if raw == 0 { Some(None) } else { None }
}

/// Whether this row is the one that may have no end: the last one, in a block that says so.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires row < rows,
    ensures out <==> (open && row + 1 == rows),
))]
pub(super) fn is_open_row(row: usize, rows: usize, open: bool) -> bool {
    open && row == rows - 1
}

/// Whether a header may state this summary. An empty block states zeros.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (flags <= 1 && (count > 0 || (first == 0 && last == Some(0i64)))),
))]
pub(super) fn is_summary(flags: u32, count: u32, first: i64, last: Option<i64>) -> bool {
    let empty = first == 0 && match last { Some(end) => end == 0, None => false };
    flags <= 1 && (count > 0 || empty)
}

/// Where the payloads start: after the header and the three words of each row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(end) ==> (end as int == rows as int * 24 + header as int),
        out is None ==> (rows as int * 24 + header as int > usize::MAX as int),
))]
pub(super) fn columns_end(rows: usize, header: usize) -> Option<usize> {
    match rows.checked_mul(24) { Some(columns) => columns.checked_add(header), None => None }
}

/// Whether a payload ends after it starts and inside the slab.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (start <= stop && stop <= room),
))]
pub(super) fn is_extent(start: usize, stop: usize, room: usize) -> bool {
    start <= stop && stop <= room
}
