//! Lengths, offsets and row counts of a run index file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// Every physical row has an id of sixteen bytes.
pub open spec fn block_bytes(rows: int) -> int {
    16 * rows
}

/// The directory charge, recency edge storage, and both inventories.
pub open spec fn prefix_room(directory: int, topology: int, node_bytes: int, page_bytes: int) -> int {
    16 * directory + 65_536 + 2 * topology + node_bytes + page_bytes
}

pub open spec fn within(start: int, end: int, length: int) -> bool {
    start <= end && end <= length
}

/// Only a rewrite from a file without membership keeps the first format.
pub open spec fn first_format(rewrites: bool, membership: bool) -> bool {
    rewrites && !membership
}
}

/// Whether the prefix that was read has the length that its publication states.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (read as int == stated as int),
))]
pub(super) fn prefix_matches(read: usize, stated: u32) -> bool {
    read as u64 == stated as u64
}

/// Whether `bytes` fill the block from `start` to `end`, with no row cut short.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (start as int + bytes as int == end as int && rest == 0),
))]
pub(super) fn whole_block(start: u64, end: u64, bytes: usize, rest: usize) -> bool {
    rest == 0 && start <= end && end - start == bytes as u64
}

/// The place of a block in a file of `length` bytes that is held in memory.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> within(start as int, end as int, length as int),
        out matches Some(place) ==> (place.0 as int == start as int && place.1 as int == end as int),
))]
pub(super) fn block_place(start: u64, end: u64, length: usize) -> Option<(usize, usize)> {
    if start <= end && end <= length as u64 { Some((start as usize, end as usize)) } else { None }
}

/// Whether statistics follow the topology and its blocks.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> ((statistics as int) < (length as int)),
))]
pub(super) fn leaves_suffix(statistics: u64, length: u64) -> bool {
    statistics < length
}

/// Children precede their parent, so the root is the last node.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> nodes == 0,
        out matches Some(root) ==> (root as int + 1 == nodes as int),
))]
pub(super) fn root_of(nodes: usize) -> Option<usize> {
    if nodes == 0 { None } else { Some(nodes - 1) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(room) ==> (room as int == prefix_room(directory as int, topology as int,
            nodes as int * node_size as int, pages as int * page_size as int)),
        out is None ==> prefix_room(directory as int, topology as int,
            nodes as int * node_size as int, pages as int * page_size as int) > usize::MAX as int,
))]
pub(super) fn allocation_room(
    directory: usize, topology: usize, nodes: usize, node_size: usize, pages: usize, page_size: usize,
) -> Option<usize> {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(nodes as int * node_size as int >= 0) by(nonlinear_arith)
            requires nodes >= 0, node_size >= 0;
        assert(pages as int * page_size as int >= 0) by(nonlinear_arith)
            requires pages >= 0, page_size >= 0;
    }
    let node_bytes = match nodes.checked_mul(node_size) { Some(n) => n, None => return None };
    let page_bytes = match pages.checked_mul(page_size) { Some(n) => n, None => return None };
    // Each twelve-byte edge decodes into a timestamp and an index, at most sixteen bytes.
    let edges = match topology.checked_mul(2) { Some(n) => n, None => return None };
    let inventory = match count_node(edges, node_bytes, page_bytes) { Some(n) => n, None => return None };
    let charge = match directory.checked_mul(16) { Some(n) => n, None => return None };
    match charge.checked_add(inventory) {
        Some(bytes) => bytes.checked_add(65_536),
        None => None,
    }
}

/// Whether the memory that was reserved covers what the prefix can allocate.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (needed as int <= reserved as int),
))]
pub(super) fn covers(reserved: usize, needed: usize) -> bool {
    reserved >= needed
}

/// The inventory of the statistics once one more node, with `extra` bytes of its own, is counted.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(sum) ==> (sum as int == held as int + node as int + extra as int),
        out is None ==> (held as int + node as int + extra as int > usize::MAX as int),
))]
pub(super) fn count_node(held: usize, node: usize, extra: usize) -> Option<usize> {
    match held.checked_add(node) {
        Some(sum) => sum.checked_add(extra),
        None => None,
    }
}

/// Whether a block of `bytes` holds the ids of exactly `rows` rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (block_bytes(rows as int) == bytes as int),
))]
pub(super) fn rows_fill(rows: usize, bytes: usize) -> bool {
    bytes % 16 == 0 && bytes / 16 == rows
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> first_format(rewrites, membership),
))]
pub(super) fn keeps_first_format(rewrites: bool, membership: bool) -> bool {
    rewrites && !membership
}

/// How many blocks follow the prefix: one for each page, and none in the first format.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures first ==> out == 0, !first ==> out == pages,
))]
pub(super) fn block_count(first: bool, pages: usize) -> usize {
    if first { 0 } else { pages }
}

/// The place in the file of `position` in the statistics, which begin at `offset`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(at) ==> (at as int == offset as int + position as int),
        out is None ==> (offset as int + position as int > u64::MAX as int),
))]
pub(super) fn file_place(offset: u64, position: u64) -> Option<u64> {
    offset.checked_add(position)
}

/// The place in the statistics of `at` in the file. `None` in front of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> offset <= at,
        out matches Some(position) ==> (offset as int + position as int == at as int),
))]
pub(super) fn statistics_place(at: u64, offset: u64) -> Option<u64> {
    if at < offset { None } else { Some(at - offset) }
}
