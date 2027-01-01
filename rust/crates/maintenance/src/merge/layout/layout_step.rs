//! Page tree routes, recency cells and row sums of a merged file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A path may consume the entire IID, but a child needs a remaining digit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> length <= 64,
))]
pub(crate) fn path_fits(length: usize) -> bool {
    length <= 64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> depth < length,
))]
pub(crate) fn has_child(length: usize, depth: usize) -> bool {
    depth < length
}

/// Each nonempty run must claim a distinct slot of the four-way branch.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> previous_leaves == Some(0usize),
))]
pub(crate) fn vacant_child(previous_leaves: Option<usize>) -> bool {
    match previous_leaves { Some(rows) => rows == 0, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 == (if time < low { time } else { low }),
        out.1 == (if time > high { time } else { high }),
))]
pub(crate) fn include_recency(low: i64, high: i64, time: i64) -> (i64, i64) {
    (if time < low { time } else { low }, if time > high { time } else { high })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> prior || erase,
))]
pub(crate) fn holds_erase(prior: bool, erase: bool) -> bool {
    prior || erase
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> scheduled != current,
))]
pub(crate) fn change_cell(current: i64, scheduled: i64) -> bool {
    scheduled != current
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> high > boundary,
))]
pub(crate) fn needs_replay(high: i64, boundary: i64) -> bool {
    high > boundary
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> waiting == reserved,
))]
pub(crate) fn replay_full(waiting: usize, reserved: usize) -> bool {
    waiting == reserved
}

/// Whether every row so far is of one unit.
pub(crate) enum Owner {
    One,
    Shared,
}

/// How the pages under one IID path are written.
pub(crate) enum TreeRoute {
    Nil,
    /// One page that fits is written as it is.
    Single,
    /// The pages are read together and cut again.
    Gather,
    /// The path is as long as an IID, so nothing separates the pages.
    Deep,
    Branch,
}

/// Where a recency cell lies from the one that is written.
pub(crate) enum Visit {
    Passed,
    Here,
    Later,
}

/// What the open part of a trie does before a row joins it.
pub(crate) enum Turn {
    Stay,
    /// The entity whose pages are open gets a bucket of its own.
    Separate,
    /// The row takes another bucket at this level of the spine.
    Leave(usize),
}

/// How a trie gives up rows that do not fit on one page.
pub(crate) enum SplitRoute {
    /// One more page of the open entity.
    Page,
    /// The first page of an entity that fills the rows alone.
    Entity,
    Buckets,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn kept_whole(leaves: usize, rows: usize, fits: bool) -> bool {
    leaves == 1 && rows > 0 && fits
}

pub open spec fn gathered(leaves: usize, at_depth: bool, fits: bool) -> bool {
    leaves > 0 && ((leaves == 1 && at_depth) || fits)
}

pub open spec fn sum(left: usize, right: usize) -> Option<usize> {
    if left + right > usize::MAX { None } else { Some((left + right) as usize) }
}

pub open spec fn sooner(known: Option<i64>, found: i64) -> i64 {
    match known {
        Some(cell) => if cell <= found { cell } else { found },
        None => found,
    }
}
}

/// `units` counts the units of the next row, and `same` says that its one unit is the known one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is One <==> units == 1 && (empty || same),
))]
pub(crate) fn owner(empty: bool, units: usize, same: bool) -> Owner {
    if units == 1 && (empty || same) { Owner::One } else { Owner::Shared }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Nil <==> leaves == 0,
        out is Single <==> kept_whole(leaves, rows, fits),
        out is Gather <==> gathered(leaves, at_depth, fits) && !kept_whole(leaves, rows, fits),
        out is Deep <==> leaves > 0 && !gathered(leaves, at_depth, fits) && !kept_whole(leaves, rows, fits) && depth >= 64,
))]
pub(crate) fn tree_route(leaves: usize, rows: usize, at_depth: bool, fits: bool, depth: usize) -> TreeRoute {
    if leaves == 0 {
        TreeRoute::Nil
    } else if leaves == 1 && rows > 0 && fits {
        TreeRoute::Single
    } else if (leaves == 1 && at_depth) || fits {
        TreeRoute::Gather
    } else if depth >= 64 {
        TreeRoute::Deep
    } else {
        TreeRoute::Branch
    }
}

/// Whether the path of the first leaf, whose length is `first`, ends at `depth`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> first == Some(depth),
))]
pub(crate) fn stands_at(first: Option<usize>, depth: usize) -> bool {
    match first { Some(length) => length == depth, None => false }
}

/// `left` is the first level whose bucket the row leaves, `entity` says that the pages of one entity are open, and `other`
/// whether the held rows are of another entity than the row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Leave <==> left is Some,
        out matches Turn::Leave(level) ==> left == Some(level),
        out is Separate <==> left is None && entity && other == Some(true),
))]
pub(crate) fn turn(left: Option<usize>, entity: bool, other: Option<bool>) -> Turn {
    match (left, other) {
        (Some(level), _) => Turn::Leave(level),
        (None, Some(true)) if entity => Turn::Separate,
        (None, _) => Turn::Stay,
    }
}

/// `entity` says that the pages of one entity are open, and `alone` that the held rows are of one entity.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Page <==> entity,
        out is Entity <==> !entity && alone,
))]
pub(crate) fn split_route(entity: bool, alone: bool) -> SplitRoute {
    if entity { SplitRoute::Page } else if alone { SplitRoute::Entity } else { SplitRoute::Buckets }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (read == declared),
))]
pub(crate) fn rows_agree(read: usize, declared: usize) -> bool {
    read == declared
}

/// An IID has 64 buckets of two bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (depth < 64),
))]
pub(crate) fn depth_fits(depth: usize) -> bool {
    depth < 64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires last matches Some(depth) ==> depth < usize::MAX,
    ensures
        last is None ==> out == start,
        last matches Some(depth) ==> out == depth + 1,
))]
pub(crate) fn next_depth(last: Option<usize>, start: usize) -> usize {
    match last {
        Some(depth) => depth + 1,
        None => start,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == sum(left, right),
))]
pub(crate) fn joined(left: usize, right: usize) -> Option<usize> {
    if left > usize::MAX - right { None } else { Some(left + right) }
}

/// A buffered row is charged for itself and for its copy on the page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == sum(bytes, bytes),
))]
pub(crate) fn doubled(bytes: usize) -> Option<usize> {
    if bytes > usize::MAX - bytes { None } else { Some(bytes + bytes) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (rows == 0 && levels == 0),
))]
pub(crate) fn trie_empty(rows: usize, levels: usize) -> bool {
    rows == 0 && levels == 0
}

/// `first` and `last` are the cells of the oldest and the newest row that is looked at.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Passed <==> last < cell,
        out is Later <==> last >= cell && first > cell,
))]
pub(crate) fn visit(first: i64, last: i64, cell: i64) -> Visit {
    if last < cell {
        Visit::Passed
    } else if first > cell {
        Visit::Later
    } else {
        Visit::Here
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == sooner(known, found),
        out <= found,
))]
pub(crate) fn earlier(known: Option<i64>, found: i64) -> i64 {
    match known {
        Some(cell) => if cell <= found { cell } else { found },
        None => found,
    }
}

/// The rows that a split has written, of which `rest` are left.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires rest <= rows,
    ensures out + rest == rows,
))]
pub(crate) fn closed_rows(rows: usize, rest: usize) -> usize {
    rows - rest
}
