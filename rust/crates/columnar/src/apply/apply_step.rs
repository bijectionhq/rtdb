//! The rows and the memory of an Apply output: where a row stands, how many rows fit, and what each part is charged.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The most rows that an output may have. The offsets of its lists are `i32`.
pub(super) open spec fn most_rows() -> int { 0x7fff_ffff }

/// The rows from `place` on that stand for the rows `start..end`.
pub(super) open spec fn moved(place: int, start: int, end: int) -> (int, int) { (place, place + (end - start)) }

/// What the vectors of a column over `pages` pages are charged.
pub(super) open spec fn column_bytes(pages: int, each: int) -> int { pages * each + 512 }

}

/// The rows of an output that has `held` rows and takes `rows` more. `None` where it would have too many.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(end) => end == held + rows && end <= most_rows(),
        None => held + rows > most_rows(),
    },
))]
pub(super) fn end_after(held: usize, rows: usize) -> Option<usize> {
    if held <= 0x7fff_ffff && rows <= 0x7fff_ffff - held { Some(held + rows) } else { None }
}

/// The row of the whole output at `row` of a selection of its rows `start..end`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(at) => at == start + row && at < end,
        None => start + row >= end,
    },
))]
pub(super) fn row_at(start: usize, end: usize, row: usize) -> Option<usize> {
    if start < end && row < end - start { Some(start + row) } else { None }
}

/// The rows of a page that stand for the rows `start..end` of the output, where the first of them is at `place`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(rows) => start <= end && (rows.0 as int, rows.1 as int) == moved(place as int, start as int, end as int),
        None => end < start || place + (end - start) > usize::MAX,
    },
))]
pub(super) fn page_rows(place: usize, start: usize, end: usize) -> Option<(usize, usize)> {
    if end < start || end - start > usize::MAX - place { None } else { Some((place, place + (end - start))) }
}

/// The rows that one outer row gives: those of its page, and one row of nulls where it has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        page matches Some(rows) ==> out == rows,
        page is None ==> out == 1,
))]
pub(super) fn span_rows(page: Option<usize>) -> usize {
    page.unwrap_or(1)
}

/// The charge of a column before its vectors: `each` bytes for each page, and 512 for the rest.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(bytes) => bytes == column_bytes(pages as int, each as int),
        None => column_bytes(pages as int, each as int) > usize::MAX,
    },
))]
pub(super) fn column_charge(pages: usize, each: usize) -> Option<usize> {
    let Some(bytes) = pages.checked_mul(each) else { return None };
    bytes.checked_add(512)
}

/// How many owners a selected page has beside the `others` of its cells, and the bytes of their list.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(list) => list.0 == others + 1 && list.1 == (others + 1) * each,
        None => others + 1 > usize::MAX || (others + 1) * each > usize::MAX,
    },
))]
pub(super) fn owner_list(others: usize, each: usize) -> Option<(usize, usize)> {
    let Some(count) = others.checked_add(1) else { return None };
    match count.checked_mul(each) {
        Some(bytes) => Some((count, bytes)),
        None => None,
    }
}

/// Four times `bytes`: a value, what a copy of it doubles, and the descriptors of both.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out { Some(all) => all == bytes * 4, None => bytes * 4 > usize::MAX },
))]
pub(super) fn fourfold(bytes: usize) -> Option<usize> {
    bytes.checked_mul(4)
}

/// The charge of one vector: its logical type, and four times the bytes of a source.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out { Some(all) => all == logical + source * 4, None => logical + source * 4 > usize::MAX },
))]
pub(super) fn vector_charge(logical: usize, source: usize) -> Option<usize> {
    let Some(sources) = fourfold(source) else { return None };
    logical.checked_add(sources)
}

/// The bytes that a selection keeps once a vector with room for `owners` owners of `each` bytes is added to `kept`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out { Some(all) => all == kept + owners * each, None => kept + owners * each > usize::MAX },
))]
pub(super) fn kept_after(kept: usize, owners: usize, each: usize) -> Option<usize> {
    let Some(bytes) = owners.checked_mul(each) else { return None };
    kept.checked_add(bytes)
}

/// The bytes of an array outside its buffers. An array that says less than its buffers has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        whole >= buffers ==> out + buffers == whole,
        whole < buffers ==> out == 0,
))]
pub(super) fn descriptor_bytes(whole: usize, buffers: usize) -> usize {
    if whole >= buffers { whole - buffers } else { 0 }
}

/// Whether the output is one page, which can then be lent as it stands.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (spans == 1 && pages == 1),
))]
pub(super) fn is_one_page(spans: usize, pages: usize) -> bool {
    spans == 1 && pages == 1
}

/// Whether the field of a list may hold nulls: its type says so, or the array has some.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (!declared && nulls == 0),
))]
pub(super) fn is_nullable(declared: bool, nulls: usize) -> bool {
    declared || nulls != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (sole && stable),
))]
pub(crate) fn lend_page(sole: bool, stable: bool) -> bool {
    sole && stable
}
