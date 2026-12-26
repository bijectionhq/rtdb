//! The numbers of a census aggregate: its counters, its moments, and what a row weighs in its indexes.
//!
//! `verification/verus/w17_c05_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn counted(row: Option<i64>) -> int {
    match row { Some(count) => count as int, None => 0 }
}

/// A counter after one row took the place of another.
pub(crate) open spec fn moved(held: i64, before: Option<i64>, after: Option<i64>) -> int {
    held + counted(after) - counted(before)
}

pub(crate) open spec fn is_count(value: int) -> bool { i64::MIN <= value <= i64::MAX }

/// A sum of moments, which are numbers modulo 2^128.
pub(crate) open spec fn wrapped(held: u128, delta: u128) -> int {
    if held + delta <= u128::MAX { held + delta } else { held + delta - u128::MAX - 1 }
}

/// What the entries of an index weigh after a row whose cells weigh `cells` and whose key weighs `key`.
pub(crate) open spec fn weighed(total: u64, cells: u64, key: u64, entered: bool) -> int {
    if entered { total + cells + key } else { total as int }
}
}

/// Whether an aggregate has one total for each group and one for the rows of no group, and one value for each counter.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (totals == groups + 1 && values == counters),
))]
pub(crate) fn fits_register(totals: usize, groups: usize, values: usize, counters: usize) -> bool {
    totals > 0 && totals - 1 == groups && values == counters
}

/// A counter after a row that counted `before` counts `after`. None where the counter has no room.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(next) ==> next == moved(held, before, after),
        out is None ==> !is_count(moved(held, before, after)),
))]
pub(crate) fn counter_after(held: i64, before: Option<i64>, after: Option<i64>) -> Option<i64> {
    let left = match before { Some(count) => count as i128, None => 0i128 };
    let comes = match after { Some(count) => count as i128, None => 0i128 };
    let next = held as i128 + comes - left;
    if (i64::MIN as i128) <= next && next <= (i64::MAX as i128) { Some(next as i64) } else { None }
}

/// The counter of two shards together. None where the counter has no room.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(sum) ==> sum == one + other,
        out is None ==> !is_count(one + other),
))]
pub(crate) fn counters_together(one: i64, other: i64) -> Option<i64> {
    counter_after(one, None, Some(other))
}

/// The sum of two moments modulo 2^128.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == wrapped(held, delta),
))]
pub(crate) fn moments_together(held: u128, delta: u128) -> u128 {
    if delta <= u128::MAX - held {
        held + delta
    } else {
        held - (u128::MAX - delta) - 1
    }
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

/// Whether two values pass for equal: they are, or they belong to a table whose moments may differ.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (excused || same),
))]
pub(crate) fn agrees_or_excused(excused: bool, same: bool) -> bool {
    excused || same
}
