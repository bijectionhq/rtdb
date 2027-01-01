//! Pure verified decision steps for `query.rs`.
//!
//! Covers projection lattice combination and column retention, vector probe
//! dimension checks, positive live multiplicity admission, instant-series and
//! strict-scan query validation, section continuation
//! gating, vector cursor layout selection, and group admission / checked count
//! accumulation.
//!
//! `verification/verus/w9_typed_mem_steps` mounts this file and `rust/crates/read` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Pure tag mirroring `query::Projection`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProjectionKind {
    All,
    Columns,
    Expiry,
}

/// Joins two projections on the same physical table: `Expiry` dominates `All`, which dominates `Columns`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Expiry <==> (cur is Expiry || next is Expiry),
        out is All <==> (!(cur is Expiry) && !(next is Expiry) && (cur is All || next is All)),
        out is Columns <==> (cur is Columns && next is Columns),
))]
pub fn combine_projections(cur: ProjectionKind, next: ProjectionKind) -> ProjectionKind {
    match (cur, next) {
        (_, ProjectionKind::Expiry) | (ProjectionKind::Expiry, _) => ProjectionKind::Expiry,
        (_, ProjectionKind::All) | (ProjectionKind::All, _) => ProjectionKind::All,
        (ProjectionKind::Columns, ProjectionKind::Columns) => ProjectionKind::Columns,
    }
}

/// Checks whether a projection keeps a declared column.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        kind is All ==> out,
        kind is Expiry ==> !out,
        kind is Columns ==> (out <==> in_columns),
))]
pub fn projection_keeps_column(kind: ProjectionKind, in_columns: bool) -> bool {
    match kind {
        ProjectionKind::All => true,
        ProjectionKind::Columns => in_columns,
        ProjectionKind::Expiry => false,
    }
}

/// Checks whether a caller vector probe has non-empty length matching declared `dimensions`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (len > 0usize && len == dimensions as usize),
))]
pub fn narrow_vector_len_valid(len: usize, dimensions: u16) -> bool {
    len > 0 && len == (dimensions as usize)
}

/// Checks whether a `LiveRows` multiplicity is strictly positive.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> rows > 0i64,
))]
pub fn live_rows_positive(rows: i64) -> bool {
    rows > 0
}

/// A prefix, reversed order, row cap or continuation cannot describe the complete reduction input.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if !prefix && ascending && limit == 0 && !resumed { Some(ids) } else { None },
))]
pub(crate) fn complete_series_ids(ids: usize, prefix: bool, ascending: bool, limit: u32, resumed: bool) -> Option<usize> {
    if prefix || !ascending || limit != 0 || resumed { None } else { Some(ids) }
}

/// Validates the shape constraints of `Shape::InstantSeries` during `Query::check`.
#[allow(clippy::too_many_arguments)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (
            (ids_empty == has_prefix)
            && limit <= max_answer_rows
            && all_ids_valid
            && prefix_len_valid
            && filter_valid
            && !has_staged_changes
            && window_valid
        ),
))]
pub fn instant_series_shape_valid(
    ids_empty: bool,
    has_prefix: bool,
    limit: u32,
    max_answer_rows: u32,
    all_ids_valid: bool,
    prefix_len_valid: bool,
    filter_valid: bool,
    has_staged_changes: bool,
    window_valid: bool,
) -> bool {
    (ids_empty == has_prefix)
        && limit <= max_answer_rows
        && all_ids_valid
        && prefix_len_valid
        && filter_valid
        && !has_staged_changes
        && window_valid
}

/// Checks whether a `Shape::StrictScan` cell range is non-empty (`start < end_wide`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (start as u128) < end_wide,
))]
pub fn strict_scan_cells_valid(start: u64, end_wide: u128) -> bool {
    (start as u128) < end_wide
}

/// Selects the vector ranked-cursor layout tag (`4` for temporal non-point valid selection, `1` otherwise).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (valid_time && !valid_is_at) ==> out == 4u8,
        !(valid_time && !valid_is_at) ==> out == 1u8,
))]
pub fn vector_cursor_layout(valid_time: bool, valid_is_at: bool) -> u8 {
    if valid_time && !valid_is_at {
        4
    } else {
        1
    }
}

/// Computes the bytes released back to the request budget after admitting an occupied group key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires shown_bytes <= key_bytes,
    ensures
        needs_written_copy ==> out == key_bytes - shown_bytes,
        !needs_written_copy ==> out == key_bytes,
))]
pub fn admit_group_release_bytes(
    key_bytes: u64,
    shown_bytes: u64,
    needs_written_copy: bool,
) -> u64 {
    if needs_written_copy {
        key_bytes - shown_bytes
    } else {
        key_bytes
    }
}

/// Checks whether the open group map has reached its group count `limit`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> held >= limit,
))]
pub fn group_count_at_limit(held: usize, limit: usize) -> bool {
    held >= limit
}

/// Overflow-checked addition for positive `LiveRows` multiplicity into an optional `i64` counter.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires delta > 0i64,
    ensures
        total is None ==> out is None,
        total matches Some(t) ==> ((t as int) + (delta as int) <= i64::MAX as int
            ==> out == Some((t + delta) as i64)),
        total matches Some(t) ==> ((t as int) + (delta as int) > i64::MAX as int
            ==> out is None),
))]
pub fn checked_count_add(total: Option<i64>, delta: i64) -> Option<i64> {
    match total {
        Some(t) => {
            if t <= i64::MAX - delta {
                Some(t + delta)
            } else {
                None
            }
        }
        None => None,
    }
}

/// Checks whether a transient distinct-count accumulator holds bytes that must be released.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> bytes > 0u64,
))]
pub fn transient_bytes_release_needed(bytes: u64) -> bool {
    bytes > 0
}

/// Checks whether a query admits its section continuation cursor (`Query::admits_section`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!has_section_after || (staged_empty && premise_may_go_on)),
))]
pub fn admits_section_resume(
    has_section_after: bool,
    staged_empty: bool,
    premise_may_go_on: bool,
) -> bool {
    !has_section_after || (staged_empty && premise_may_go_on)
}

/// Checks whether a query is an all-place instant-series read (`Query::is_all_place_series`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_instant_series && every_place),
))]
pub fn is_all_place_series_query(is_instant_series: bool, every_place: bool) -> bool {
    is_instant_series && every_place
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn reduction_requires_the_complete_ascending_input() {
    assert_eq!(complete_series_ids(2, false, true, 0, false), Some(2));
    assert_eq!(complete_series_ids(2, true, true, 0, false), None);
    assert_eq!(complete_series_ids(2, false, false, 0, false), None);
    assert_eq!(complete_series_ids(2, false, true, 1, false), None);
    assert_eq!(complete_series_ids(2, false, true, 0, true), None);
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out { Some(n) => n == entries, None => entries > i64::MAX },
))]
pub(super) fn distinct_total(entries: usize) -> Option<i64> {
    if entries as u64 > i64::MAX as u64 { None } else { Some(entries as i64) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if overflow { None } else { Some(value) },
))]
pub(super) fn decimal_output<T>(overflow: bool, value: T) -> Option<T> {
    if overflow { None } else { Some(value) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (!has_copy && earlier),
))]
pub(super) fn copy_written(has_copy: bool, earlier: bool) -> bool {
    earlier && !has_copy
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if held >= limit { None } else { Some(bytes as u64) },
))]
pub(super) fn vacant_charge(held: usize, limit: usize, bytes: usize) -> Option<u64> {
    if group_count_at_limit(held, limit) { None } else { Some(bytes as u64) }
}
