//! Pure aggregate selection, sizing and rank decisions.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn valid_index(ordinal: usize) -> bool {
    ordinal < i32::MAX as usize
}

pub(crate) open spec fn selection(prior: usize, count: usize) -> Option<usize> {
    if prior as int + count as int <= i32::MAX as int {
        Some((prior + count) as usize)
    } else {
        None
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (factories == expressions),
))]
pub(crate) fn factory_count_matches(factories: usize, expressions: usize) -> bool {
    factories == expressions
}

/// A uniform prefix needs a bitmap only when its destination changes after the first row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> (row > 0 && prior != keep),
    out matches Some(destination) ==> destination == keep,
))]
pub(super) fn uniform_destination(prior: bool, row: usize, keep: bool) -> Option<bool> {
    if row == 0 || prior == keep { Some(keep) } else { None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn only_a_change_after_the_first_row_needs_a_bitmap() {
    for keep in [false, true] {
        assert_eq!(uniform_destination(true, 0, keep), Some(keep));
        assert_eq!(uniform_destination(keep, 1, keep), Some(keep));
        assert_eq!(uniform_destination(!keep, 1, keep), None);
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (parallel && columns != 0),
))]
pub(crate) fn global_parallel(parallel: bool, columns: usize) -> bool {
    parallel && columns != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (parallel && !closed),
))]
pub(crate) fn group_parallel(parallel: bool, closed: bool) -> bool {
    parallel && !closed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == if used <= baseline { limit as int } else if used as int - baseline as int >= limit { 0int } else { limit as int - (used as int - baseline as int) },
))]
pub(crate) fn spill_room(limit: usize, used: usize, baseline: usize) -> usize {
    limit.saturating_sub(used.saturating_sub(baseline))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (valid_index(ordinal)),
))]
pub(crate) fn ordinal_fits(ordinal: usize) -> bool {
    ordinal < i32::MAX as usize
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (mapped == rows),
))]
pub(crate) fn whole_batch(mapped: usize, rows: usize) -> bool {
    mapped == rows
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (distinct && argument && !extremum),
))]
pub(crate) fn distinct_needed(distinct: bool, argument: bool, extremum: bool) -> bool {
    distinct && argument && !extremum
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == selection(prior, count),
))]
pub(crate) fn selected_total(prior: usize, count: usize) -> Option<usize> {
    match prior.checked_add(count) {
        Some(total) => if total <= i32::MAX as usize { Some(total) } else { None },
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is None <==> (groups as int * 64 + 4096 > usize::MAX as int),
        out matches Some(n) ==> n as int == groups as int * 64 + 4096,
))]
pub(crate) fn list_bytes(groups: usize) -> Option<usize> {
    let scaled = match groups.checked_mul(64) {
        Some(n) => n,
        None => return None,
    };
    scaled.checked_add(4096)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!continuous && borrowable),
))]
pub(crate) fn borrow_winner(continuous: bool, borrowable: bool) -> bool {
    !continuous && borrowable
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if borrow { (0usize, groups) } else { (groups, 0usize) },
))]
pub(crate) fn result_capacities(borrow: bool, groups: usize) -> (usize, usize) {
    if borrow { (0, groups) } else { (groups, 0) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if descending { (right, left) } else { (left, right) },
))]
pub(crate) fn ordered_pair(left: usize, right: usize, descending: bool) -> (usize, usize) {
    if descending { (right, left) } else { (left, right) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if available == 0 { 1usize } else if available > 4096 { 4096usize } else { available },
))]
pub(crate) fn run_size(available: usize) -> usize {
    if available == 0 { 1 } else if available > 4096 { 4096 } else { available }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (has_order && array),
))]
pub(crate) fn ordered_collection(has_order: bool, array: bool) -> bool {
    has_order && array
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is None <==> (rows as int * 16 + 512 > usize::MAX as int),
        out matches Some(n) ==> n as int == rows as int * 16 + 512,
))]
pub(crate) fn order_page_bytes(rows: usize) -> Option<usize> {
    let scaled = match rows.checked_mul(16) {
        Some(n) => n,
        None => return None,
    };
    scaled.checked_add(512)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (int64 && nulls == 0),
))]
pub(crate) fn dense_groups(int64: bool, nulls: usize) -> bool {
    int64 && nulls == 0
}

/// An aggregate without a filter takes every row; a filter takes only the rows that it selects.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (selected is None || selected == Some(true)),
))]
pub(super) fn row_kept(selected: Option<bool>) -> bool {
    match selected {
        Some(selected) => selected,
        None => true,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn only_a_filter_that_rejects_the_row_drops_it() {
    assert!(row_kept(None));
    assert!(row_kept(Some(true)));
    assert!(!row_kept(Some(false)));
}

/// Adjacent aggregates share a bound filter only when evaluating it once or twice gives the same rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(draws || volatile),
))]
pub(super) fn filter_shared(draws: bool, volatile: bool) -> bool {
    !draws && !volatile
}

/// A page keeps its last selection only for the same program, and never for one that draws.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(draws || !same),
))]
pub(crate) fn selection_reused(draws: bool, same: bool) -> bool {
    same && !draws
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn only_a_stable_filter_is_shared_and_only_its_own_selection_is_reused() {
    for (first, second) in [(false, false), (false, true), (true, false), (true, true)] {
        assert_eq!(filter_shared(first, second), (first, second) == (false, false));
        assert_eq!(selection_reused(first, second), (first, second) == (false, true));
    }
}

/// Only these collections read ORDER BY columns alongside the aggregate argument.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (id is ArrayAgg || id is StCollect || id is StMakeLine),
))]
pub(super) fn collection_step(id: rtdb_lang::AggregateId) -> bool {
    matches!(id, rtdb_lang::AggregateId::ArrayAgg | rtdb_lang::AggregateId::StCollect | rtdb_lang::AggregateId::StMakeLine)
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn ordered_collections_include_geometry_but_exclude_extent_and_vectors() {
    use rtdb_lang::AggregateId;
    assert!(collection_step(AggregateId::ArrayAgg));
    assert!(collection_step(AggregateId::StCollect));
    assert!(collection_step(AggregateId::StMakeLine));
    assert!(!collection_step(AggregateId::StExtent));
    assert!(!collection_step(AggregateId::StUnion));
    assert!(!collection_step(AggregateId::VecAgg));
}
