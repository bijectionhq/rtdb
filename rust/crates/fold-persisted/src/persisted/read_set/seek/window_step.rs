//! What a row window may read and when it ends, and where a count of batches or a page of cells goes on.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Minimum IID-partitioned persisted trie leaf blocks a bounded row window may scan.
/// Covers a depth-2 4-way IID radix trie (16 leaves) even for `limit = 1` non-point range seeks.
const MIN_PERSISTED_WINDOW_BLOCKS: usize = 16;

/// Maximum IID-partitioned persisted trie leaf blocks a bounded row window may scan.
/// Keeps unindexed persisted range scans bounded even for large page limits.
const MAX_PERSISTED_WINDOW_BLOCKS: usize = 256;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn blocks(limit: usize) -> int {
    if limit + 1 < 16 { 16 } else if limit + 1 > 256 { 256 } else { limit + 1 }
}

/// `value`, or the greatest count where it is past every count.
pub(super) open spec fn capped(value: int) -> int { if value > usize::MAX { usize::MAX as int } else { value } }

/// The first position after a restore record at `restored`, where zero says that there is none.
pub(super) open spec fn resumed(restored: u64) -> int {
    if restored == 0 { 0 } else if restored == u64::MAX { u64::MAX as int } else { restored + 1 }
}
}

/// Include one lookahead block within the persisted scan bounds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int == blocks(limit),
    16 <= out <= 256,
))]
fn persisted_blocks(limit: usize) -> usize {
    let wanted = capped_sum(limit, 1);
    if wanted < MIN_PERSISTED_WINDOW_BLOCKS { MIN_PERSISTED_WINDOW_BLOCKS }
    else if wanted > MAX_PERSISTED_WINDOW_BLOCKS { MAX_PERSISTED_WINDOW_BLOCKS }
    else { wanted }
}

/// Live rows, versions and headers share the first limit. Persisted rows use the second.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 as int == capped(limit + page_limit),
    out.1 as int == capped(blocks(limit) * page_limit),
))]
pub(super) fn window_limits(limit: usize, page_limit: usize) -> (usize, usize) {
    (capped_sum(limit, page_limit), capped_product(persisted_blocks(limit), page_limit))
}

/// A later charge that fits cannot reopen a spent window.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> (!over && admitted),
))]
pub(super) fn over_after_charge(over: bool, admitted: bool) -> bool {
    over || !admitted
}

/// Whether a window ends before its limit. One that gave no key out reads on.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (gave && over),
))]
pub(super) fn window_ended(gave: bool, over: bool) -> bool {
    gave && over
}

/// The sum of two sizes, or the greatest count where it is past every count.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int == capped(one + other),
))]
pub(super) fn capped_sum(one: usize, other: usize) -> usize {
    if one > usize::MAX - other { usize::MAX } else { one + other }
}

/// `count` parts of one size.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int == capped(count * size),
))]
pub(super) fn capped_product(count: usize, size: usize) -> usize {
    match count.checked_mul(size) {
        Some(all) => all,
        None => usize::MAX,
    }
}

/// What an event is charged beside the bytes of its value, if it has one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int == match value { Some(bytes) => capped(overhead + bytes), None => overhead as int },
))]
pub(super) fn event_charge(overhead: usize, value: Option<usize>) -> usize {
    match value {
        Some(bytes) => capped_sum(overhead, bytes),
        None => overhead,
    }
}

/// The first position that a count goes from, up to `through`. `None` where the restore leaves nothing to count.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Some(first) => first as int == resumed(restored) && first <= through,
        None => resumed(restored) > through,
    },
))]
pub(super) fn first_counted(restored: u64, through: u64) -> Option<u64> {
    let first = if restored == 0 { 0 } else if restored == u64::MAX { u64::MAX } else { restored + 1 };
    if first <= through { Some(first) } else { None }
}

/// Whether the batches at one position name a label of the scope, or none where no batch is held.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if held == 0 { None } else { Some(meeting > 0) },
))]
pub(super) fn any_named(held: u64, meeting: u64) -> Option<bool> {
    if held == 0 { None } else { Some(meeting > 0) }
}

/// Whether a batch was written by the time of the cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> written <= cut,
))]
pub(super) fn stands_by(written: i64, cut: i64) -> bool {
    written <= cut
}

/// Whether a read at `position` sees all of a head that ends at `head`. An empty head hides nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> match head { Some(last) => position >= last, None => true },
))]
pub(super) fn covers_head(position: i64, head: Option<i64>) -> bool {
    match head {
        Some(last) => position >= last,
        None => true,
    }
}

/// The cell that the next page begins with after the whole cell `first`. `None` at the end of the range.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Some(next) => next as int == first + 1 && next < end,
        None => first == u64::MAX || first + 1 >= end,
    },
))]
pub(super) fn next_cell(first: u64, end: u128) -> Option<u64> {
    if first == u64::MAX { return None; }
    let next = first + 1;
    if (next as u128) < end { Some(next) } else { None }
}

/// Whether a page is filled by one cell, which cannot be split.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> first == boundary,
))]
pub(super) fn one_dense_cell(first: u64, boundary: u64) -> bool {
    first == boundary
}

/// Whether a page would hold more rows than one cell may.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> rows > most,
))]
pub(super) fn past_cell_rows(rows: usize, most: usize) -> bool {
    rows > most
}

/// How many ids a page looks for: one more than it gives, which tells where the next page begins.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int == capped(target + 1),
    target < usize::MAX ==> out > target,
))]
pub(super) fn probed_ids(target: usize) -> usize {
    capped_sum(target, 1)
}
