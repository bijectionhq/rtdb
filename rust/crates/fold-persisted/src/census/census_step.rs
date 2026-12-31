//! The numbers of a census aggregate: its totals, and what a row weighs in its indexes.
//!
//! `verification/verus/w17_c05_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// What the entries of an index weigh after a row whose cells weigh `cells` and whose key weighs `key`.
pub(crate) open spec fn weighed(total: u64, cells: u64, key: u64, entered: bool) -> int {
    if entered { total + cells + key } else { total as int }
}
}

/// Whether an aggregate keeps an entry for a table with `live` rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (live > 0),
))]
pub(crate) fn holds_rows(live: u64) -> bool {
    live > 0
}

/// The weight of the cells of an entry after one more. None where the weight has no room.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(sum) ==> sum == held + more,
        out is None ==> held + more > u64::MAX,
))]
pub(crate) fn weight_with(held: u64, more: u64) -> Option<u64> {
    if more <= u64::MAX - held { Some(held + more) } else { None }
}

/// What the entries of a row weigh after one more index. An index that does not hold the row adds nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(sum) ==> sum == weighed(total, cells, key, entered),
        out is None ==> weighed(total, cells, key, entered) > u64::MAX,
))]
pub(crate) fn entries_with(total: u64, cells: u64, key: u64, entered: bool) -> Option<u64> {
    if !entered {
        return Some(total);
    }
    match weight_with(cells, key) {
        Some(entry) => weight_with(total, entry),
        None => None,
    }
}

/// Whether an index holds a row, of whose `columns` columns `present` have a value: an ordered index holds a row that has
/// them all, and a side index one that has any.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        ordered ==> (out <==> present == columns),
        !ordered ==> (out <==> present > 0),
))]
pub(crate) fn enters_index(ordered: bool, present: usize, columns: usize) -> bool {
    if ordered { present == columns } else { present > 0 }
}

/// The weight of a storage key: its bytes and the kind before them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if length < u64::MAX { length + 1 } else { length as int },
))]
pub(crate) fn key_weight(length: u64) -> u64 {
    if length < u64::MAX { length + 1 } else { length }
}

/// Whether the rows of a table are counted. The two tables that the fold writes for itself are not.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!time_map && !group_counts),
))]
pub(crate) fn counts_table(time_map: bool, group_counts: bool) -> bool {
    !time_map && !group_counts
}

/// Whether a field counts into the value of a row. Its id weighs as the key, and its written basis is no part of the document.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !id && !written_basis,
))]
pub(crate) fn weighs_as_value(id: bool, written_basis: bool) -> bool {
    !id && !written_basis
}

/// Whether a row of a table with these indexes has entries to weigh.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> ordered + side > 0,
))]
pub(crate) fn has_indexes(ordered: usize, side: usize) -> bool {
    ordered > 0 || side > 0
}
