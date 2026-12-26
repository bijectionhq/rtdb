//! Which statistics of a table a plan may see, how many candidates a page fetches at once, and what a read records.
//!
//! `verification/verus/w19_c03_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why a plan gets no statistics of a table.
#[derive(Clone, Copy)]
pub(super) enum Withheld {
    /// They would tell of rows that the reader may not see.
    Disclosure,
    /// Versions that hold for a time make the count of a table differ from that of its visible rows.
    Temporal,
    /// The statistics are those of the head, and the read is of another cut.
    Stale,
    /// The table is not defined at the cut.
    Undefined,
}

/// Where the count of the distinct keys of an index comes from.
#[derive(Clone, Copy)]
pub(super) enum DistinctKeys {
    /// Nothing tells it.
    Unknown,
    /// The table has no row.
    Zero,
    /// Each row has a key of its own.
    Rows,
    /// The sketch of the one column.
    Sketch,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn at_least(a: int, b: int) -> int { if a < b { b } else { a } }

pub(super) open spec fn at_most(a: int, b: int) -> int { if a < b { a } else { b } }

/// The candidates that a batch fetches: enough for the page and one more, and never past the batch or the work that is left.
pub(super) open spec fn batch_of(limit: int, held: int, least: int, most: int, left: int) -> int {
    at_most(at_most(at_least(at_least(limit + 1 - held, 0), least), most), at_least(left, 0))
}

// lean-link: placed_selection = RTDB.Read.SelectionBinding.scanPage
pub(super) open spec fn scan_page_spec(next: Option<u64>, requested: Option<u64>) -> (Option<u64>, Option<u64>) {
    match next {
        None => (requested, None),
        Some(cell) => if requested == Some(cell) { (requested, None) } else { (next, next) },
    }
}

// lean-link: placed_selection = RTDB.Read.SelectionBinding.scanOid
pub(super) open spec fn scan_oid_spec(changed: bool, found: Option<u32>) -> Option<u32> {
    if changed { None } else { found }
}

}

/// Why a plan gets no statistics, if it gets none. What a reader may not see comes first, so that no other answer tells of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Some(Withheld::Disclosure) <==> !unrestricted || governed,
        out == Some(Withheld::Temporal) <==> unrestricted && !governed && temporal,
        out == Some(Withheld::Stale) <==> unrestricted && !governed && !temporal && !at_head,
        out == Some(Withheld::Undefined) <==> unrestricted && !governed && !temporal && at_head && !defined,
))]
pub(super) fn withheld(unrestricted: bool, governed: bool, temporal: bool, at_head: bool, defined: bool) -> Option<Withheld> {
    if !unrestricted || governed {
        Some(Withheld::Disclosure)
    } else if temporal {
        Some(Withheld::Temporal)
    } else if !at_head {
        Some(Withheld::Stale)
    } else if !defined {
        Some(Withheld::Undefined)
    } else {
        None
    }
}

/// The rows that a catalog counted. It counts none where it holds nothing of the table.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        flushed is None ==> out == 0,
        flushed matches Some(rows) ==> out == rows,
))]
pub(super) fn flushed_rows(flushed: Option<u64>) -> u64 {
    match flushed {
        Some(rows) => rows,
        None => 0,
    }
}

/// Whether anything of a table is stored: the catalog counted it, or a segment holds a row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !flushed && live == 0))]
pub(super) fn holds_rows(flushed: bool, live: u64) -> bool {
    flushed || live > 0
}

/// Whether the column sketches of a table are gone: an erase that it inherits hides those of its rows, or they were `dropped`
/// and none was made since.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        rows > 0 && !held ==> out,
        dropped && empty ==> out,
        out ==> (rows > 0 && !held) || (dropped && empty),
))]
pub(super) fn lost_sketches(rows: i64, held: bool, dropped: bool, empty: bool) -> bool {
    (rows > 0 && !held) || (dropped && empty)
}

/// Where the count of distinct keys comes from, for an index over `columns`. `by_id` says that the one column is the id.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Zero <==> columns > 0 && !(columns == 1 && by_id) && rows == 0,
        out is Rows <==> (columns == 1 && by_id) || (columns > 0 && rows > 0 && unique),
        out is Sketch <==> columns == 1 && !by_id && rows > 0 && !unique,
))]
pub(super) fn distinct_keys(columns: usize, by_id: bool, rows: u64, unique: bool) -> DistinctKeys {
    if columns == 0 {
        DistinctKeys::Unknown
    } else if columns == 1 && by_id {
        DistinctKeys::Rows
    } else if rows == 0 {
        DistinctKeys::Zero
    } else if unique {
        DistinctKeys::Rows
    } else if columns == 1 {
        DistinctKeys::Sketch
    } else {
        DistinctKeys::Unknown
    }
}

/// Whether a column has values, so that a filter on it selects a share of the rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> distinct == 0))]
pub(super) fn has_values(distinct: u64) -> bool {
    distinct > 0
}

/// Whether a page ends before a window that did not fit: the window is `unbounded` and the page has `shown` a row already.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !unbounded || !shown))]
pub(super) fn ends_before(unbounded: bool, shown: bool) -> bool {
    unbounded && shown
}

/// Whether a count may be summed from the summaries of whole sections. A label asks for each entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !in_ranges || labelled))]
pub(super) fn sums_sections(in_ranges: bool, labelled: bool) -> bool {
    in_ranges && !labelled
}

/// How many candidates a batch fetches for a page that has `held` of its `limit` rows. `least` is what the last batches earned,
/// `most` bounds every batch, and the page may examine `work`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == batch_of(limit as int, held as int, least as int, most as int, work - examined),
))]
pub(super) fn batch_size(limit: usize, held: usize, least: usize, most: usize, examined: usize, work: usize) -> usize {
    let owed = if held > limit {
        0
    } else if limit - held < most {
        limit - held + 1
    } else {
        most
    };
    let asked = if owed < least { least } else { owed };
    let batch = if asked < most { asked } else { most };
    let left = if examined < work { work - examined } else { 0 };
    if batch < left { batch } else { left }
}

/// The least batch after one that did not fill the page. The first one fetches what the page asks for alone.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= most,
        least == 1 && most >= 512 ==> out == 512,
        least != 1 ==> out == most,
))]
pub(super) fn next_least(least: usize, most: usize) -> usize {
    if least == 1 && most >= 512 { 512 } else { most }
}

/// Whether a page has examined all that it may.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> examined < work))]
pub(super) fn is_spent(examined: usize, work: usize) -> bool {
    examined >= work
}

/// Whether a page goes on inside a section: its work ended before it was full, and it `stopped` at an entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> full || !spent || !stopped))]
pub(super) fn resumes_inside(full: bool, spent: bool, stopped: bool) -> bool {
    !full && spent && stopped
}

/// The nanoseconds of a duration as a receipt states them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        nanos <= u64::MAX as u128 ==> out as int == nanos as int,
        nanos > u64::MAX as u128 ==> out == u64::MAX,
))]
pub(super) fn told_nanos(nanos: u128) -> u64 {
    if nanos <= u64::MAX as u128 { nanos as u64 } else { u64::MAX }
}

/// A bound cursor must advance into the original window. Its exclusive end can be 2^64.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (bound && start < next && next < end),
))]
// lean-link: placed_selection = RTDB.Read.SelectionBinding.scanResume
pub(super) fn scan_resume(bound: bool, start: u64, next: u64, end: u128) -> bool {
    bound && next > start && (next as u128) < end
}

/// The completed window ends at the physical boundary even if no row matched.
/// Only an intermediate boundary issues a continuation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == scan_page_spec(next, requested)))]
pub(super) fn scan_page(next: Option<u64>, requested: Option<u64>) -> (Option<u64>, Option<u64>) {
    match (next, requested) {
        (None, _) => (requested, None),
        (Some(cell), Some(end)) if cell == end => (next, None),
        (Some(_), _) => (next, next),
    }
}

/// The head catalog can supply an identity only if the definition survived from the selected cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == scan_oid_spec(changed, found)))]
pub(super) fn scan_oid(changed: bool, found: Option<u32>) -> Option<u32> {
    match found {
        Some(oid) if !changed => Some(oid),
        _ => None,
    }
}
