//! Which views a table can keep, how one scope of a view is read, and which answer is that of the view.
//!
//! `verification/verus/w39_c02_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why no table could keep a view.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Fault {
    NoColumn,
    /// The key of the view would name a column twice.
    ScopeAgain,
    Limit,
}

/// Why a read of a view is refused.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Misread {
    Scope,
    Filtered,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn within(limit: u32, most: u32) -> bool {
    1 <= limit <= most
}

/// The first fault, in the order in which a caller is told of them.
pub(crate) open spec fn fault(columns: usize, again: bool, limit: Option<u32>, most: u32) -> Option<Fault> {
    if columns == 0 {
        Some(Fault::NoColumn)
    } else if again {
        Some(Fault::ScopeAgain)
    } else if limit is Some && !within(limit->Some_0, most) {
        Some(Fault::Limit)
    } else {
        None
    }
}

pub(crate) open spec fn narrowed(total: bool, scope: usize) -> bool {
    !total && scope > 0
}
}

/// Whether a view keeps at least one row, and no more than one answer holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> within(limit, most),
))]
pub(super) fn is_within(limit: u32, most: u32) -> bool {
    limit >= 1 && limit <= most
}

/// Judges a view by itself. `limit` is that of a top k.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == fault(columns, again, limit, most),
))]
pub(super) fn judged(columns: usize, again: bool, limit: Option<u32>, most: u32) -> Option<Fault> {
    if columns == 0 { return Some(Fault::NoColumn); }
    if again { return Some(Fault::ScopeAgain); }
    match limit {
        Some(limit) => if is_within(limit, most) { None } else { Some(Fault::Limit) },
        None => None,
    }
}

/// A view is read by one value for each column of its scope, and by nothing else.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if given != columns { Some(Misread::Scope) } else if filtered { Some(Misread::Filtered) } else { None }),
))]
pub(super) fn misread(given: usize, columns: usize, filtered: bool) -> Option<Misread> {
    if given != columns {
        Some(Misread::Scope)
    } else if filtered {
        Some(Misread::Filtered)
    } else {
        None
    }
}

/// Whether the scope is read by a filter. A total is found by its group, and a view without a scope takes every row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> narrowed(total, scope),
))]
pub(super) fn is_narrowed(total: bool, scope: usize) -> bool {
    scope != 0 && !total
}

/// Whether an answer has one sum for each column of the view.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> sums == columns,
))]
pub(super) fn has_each_sum(sums: usize, columns: usize) -> bool {
    sums == columns
}

/// Whether an answer has no more rows than the view keeps.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> rows <= limit,
))]
pub(super) fn is_top(rows: usize, limit: u32) -> bool {
    rows <= limit as usize
}

/// How many rows have one distinct value. None for a key of another width, or a count below zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> (key == width && rows >= 0),
        out matches Some(counted) ==> counted as int == rows as int,
))]
pub(super) fn counted(rows: i64, key: usize, width: usize) -> Option<u64> {
    if key == width && rows >= 0 { Some(rows as u64) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if sums.len() == width { Some(sums) } else { None },
))]
pub(super) fn complete_sums(sums: Vec<i128>, width: usize) -> Option<Vec<i128>> {
    if has_each_sum(sums.len(), width) { Some(sums) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if rows.len() <= limit { Some(rows) } else { None },
))]
pub(super) fn bounded_rows<R>(rows: Vec<R>, limit: u32) -> Option<Vec<R>> {
    if is_top(rows.len(), limit) { Some(rows) } else { None }
}
