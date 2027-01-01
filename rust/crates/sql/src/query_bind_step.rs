//! Pure SQL query-binding, CTE-materialization, wildcard, lateral-join, temporal-clause,
//! and ranked-table decision steps carved from `sql::bind::query`.
//!
//! `verification/verus/w10_plsx_steps` mounts this file and `rust/crates/sql` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Placement of `DISTINCT` relative to `ORDER BY` in `select_projection`.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DistinctOrderMode {
    DistinctBeforeSort,
    SortBeforeDistinct,
}

/// Whether a CTE must be materialized (explicitly requested or volatile).
#[cfg_attr(verus_keep_ghost, verus_spec(mat =>
    ensures
        mat == (asked_materialized || is_volatile),
))]
pub(crate) fn cte_requires_materialization(asked_materialized: bool, is_volatile: bool) -> bool {
    asked_materialized || is_volatile
}

/// Whether a materialized CTE emits a `RelationNode::Let` wrapper around the query body.
#[cfg_attr(verus_keep_ghost, verus_spec(emit =>
    ensures
        emit == (asked_materialized || was_referenced),
))]
pub(crate) fn cte_let_emitted(asked_materialized: bool, was_referenced: bool) -> bool {
    asked_materialized || was_referenced
}

/// Whether a `FETCH` clause is valid (no `WITH TIES` and no competing `LIMIT`).
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (!with_ties && !has_limit),
))]
pub(crate) fn fetch_clause_valid(with_ties: bool, has_limit: bool) -> bool {
    !with_ties && !has_limit
}

/// Whether a `LIMIT`/`OFFSET` AST expression is a parameter or an unsigned ASCII-digit literal.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (is_param || (is_number && nonempty && all_ascii_digits)),
))]
pub(crate) fn row_count_digits_valid(
    is_param: bool,
    is_number: bool,
    nonempty: bool,
    all_ascii_digits: bool,
) -> bool {
    is_param || (is_number && nonempty && all_ascii_digits)
}

/// Whether left and right inputs of a SQL set operation have equal column widths.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (left_len == right_len),
))]
pub(crate) fn set_op_widths_match(left_len: usize, right_len: usize) -> bool {
    left_len == right_len
}

/// Computes the split index after the first `SELECT` tail in a `FROM`-pipeline when more tails follow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (first_projection is None) ==> (out is None),
        first_projection matches Some(i) ==> (i as int + 1 < tail_count as int
            ==> (out matches Some(b) && b as int == i as int + 1 && b < tail_count)),
        first_projection matches Some(i) ==> (i as int + 1 >= tail_count as int
            ==> (out is None)),
))]
pub(crate) fn pipeline_split_boundary(
    first_projection: Option<usize>,
    tail_count: usize,
) -> Option<usize> {
    let idx = match first_projection {
        Some(i) => i,
        None => return None,
    };
    let boundary = match idx.checked_add(1) {
        Some(b) => b,
        None => return None,
    };
    if boundary < tail_count {
        Some(boundary)
    } else {
        None
    }
}

/// Whether a `RETURNING` expression contains neither outer aggregates nor outer window functions.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (agg_count == 0 && win_count == 0),
))]
pub(crate) fn returning_outer_valid(agg_count: usize, win_count: usize) -> bool {
    agg_count == 0 && win_count == 0
}

/// Whether `select_projection` enters inferred-grouping scope (no explicit `GROUP BY` or empty grouping set,
/// yet aggregates or `HAVING` are present).
#[cfg_attr(verus_keep_ghost, verus_spec(inferred =>
    ensures
        inferred == (groups_empty && !empty_grouping_set && (has_aggregates || has_having)),
))]
pub(crate) fn select_inferred_group_scope(
    groups_empty: bool,
    empty_grouping_set: bool,
    has_aggregates: bool,
    has_having: bool,
) -> bool {
    groups_empty && !empty_grouping_set && (has_aggregates || has_having)
}

/// Whether an inferred-group `HAVING` query without explicit aggregates synthesizes a hidden `COUNT(*)`.
#[cfg_attr(verus_keep_ghost, verus_spec(needed =>
    ensures
        needed == (has_inferred_scope && aggregates_empty),
))]
pub(crate) fn select_needs_having_count_star(
    has_inferred_scope: bool,
    aggregates_empty: bool,
) -> bool {
    has_inferred_scope && aggregates_empty
}

/// Decides whether `DISTINCT` executes before `ORDER BY` (when every sort key is a projected column)
/// or after sorting.
#[cfg_attr(verus_keep_ghost, verus_spec(mode =>
    ensures
        (distinct && order_uses_projection) ==> (mode is DistinctBeforeSort),
        (!distinct || !order_uses_projection) ==> (mode is SortBeforeDistinct),
))]
pub(crate) fn distinct_order_mode(
    distinct: bool,
    order_uses_projection: bool,
) -> DistinctOrderMode {
    if distinct && order_uses_projection {
        DistinctOrderMode::DistinctBeforeSort
    } else {
        DistinctOrderMode::SortBeforeDistinct
    }
}

/// Whether an unqualified `*` wildcard appears exactly once, at the start or end of the projection list.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (wildcard_count == 1
            && (first_index == 0 || (first_index < projection_len && first_index as int + 1 == projection_len as int))),
))]
pub(crate) fn unqualified_wildcard_valid(
    wildcard_count: usize,
    first_index: usize,
    projection_len: usize,
) -> bool {
    wildcard_count == 1
        && (first_index == 0 || (first_index < projection_len && first_index + 1 == projection_len))
}

/// Whether a correlated `LATERAL` join is permitted for the given join kind (`RIGHT`/`FULL` forbid it).
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == !(has_captures && is_right_or_full),
))]
pub(crate) fn lateral_join_kind_allowed(has_captures: bool, is_right_or_full: bool) -> bool {
    !(has_captures && is_right_or_full)
}

/// Whether a temporal clause's `FOR PORTION OF` and open-ended `FROM` modifiers are legal for the target context.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == ((!portion || allow_dml_forms) && (!open_ended_from_to || allow_dml_forms)),
))]
pub(crate) fn temporal_clause_admitted(
    portion: bool,
    allow_dml_forms: bool,
    open_ended_from_to: bool,
) -> bool {
    (!portion || allow_dml_forms) && (!open_ended_from_to || allow_dml_forms)
}

/// Whether a base-table name's part count is legal (DML targets forbid 3-part names).
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (is_query || part_count <= 2),
))]
pub(crate) fn base_table_name_allowed(is_query: bool, part_count: usize) -> bool {
    is_query || part_count <= 2
}

/// Whether a ranked table function (`RTDB_SEARCH`/`RTDB_NEAREST`/`RTDB_HYBRID`) is permitted in this context.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (is_query && !with_ordinality),
))]
pub(crate) fn ranked_table_allowed(is_query: bool, with_ordinality: bool) -> bool {
    is_query && !with_ordinality
}

/// Whether `RTDB_HYBRID` received at most two weight arguments.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (weight_count <= 2),
))]
pub(crate) fn hybrid_weights_count_valid(weight_count: usize) -> bool {
    weight_count <= 2
}

/// Whether a table-alias column list width matches a scalar/list table (with optional ordinality column).
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        with_ordinality ==> (ok == (alias_col_count == 0 || alias_col_count == 2)),
        !with_ordinality ==> (ok == (alias_col_count == 0 || alias_col_count == 1)),
))]
pub(crate) fn table_alias_width_valid(alias_col_count: usize, with_ordinality: bool) -> bool {
    let expected: usize = if with_ordinality { 2 } else { 1 };
    alias_col_count == 0 || alias_col_count == expected
}

/// Whether a renamed column retains its `unnamed` flag (true iff it was unnamed and either hidden or not explicitly renamed).
#[cfg_attr(verus_keep_ghost, verus_spec(unnamed =>
    ensures
        unnamed == (was_unnamed && (is_hidden || !has_column_renames)),
))]
pub(crate) fn rename_unnamed_preserved(
    was_unnamed: bool,
    is_hidden: bool,
    has_column_renames: bool,
) -> bool {
    was_unnamed && (is_hidden || !has_column_renames)
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ExternalTime { ReadOnly, NoHistory }

/// External scans have no temporal axes. A write is refused before a history request.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if !external { Ok(filters) }
        else if !query { Err(ExternalTime::ReadOnly) }
        else if temporal { Err(ExternalTime::NoHistory) }
        else { Ok(defaults) },
))]
pub(crate) fn scan_time_step<T>(
    external: bool, query: bool, temporal: bool, filters: (T, T), defaults: (T, T),
) -> Result<(T, T), ExternalTime> {
    if !external { return Ok(filters); }
    if !query { return Err(ExternalTime::ReadOnly); }
    if temporal { return Err(ExternalTime::NoHistory); }
    Ok(defaults)
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn only_external_queries_without_history_use_default_times() {
    let scan = |external, query, temporal| scan_time_step(external, query, temporal, (1, 2), (3, 4));
    assert_eq!(scan(false, false, true), Ok((1, 2)));
    assert_eq!(scan(true, false, true), Err(ExternalTime::ReadOnly));
    assert_eq!(scan(true, true, true), Err(ExternalTime::NoHistory));
    assert_eq!(scan(true, true, false), Ok((3, 4)));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match supplied { Some(value) => value, None => fallback },
))]
pub(crate) fn supplied_or<T>(supplied: Option<T>, fallback: T) -> T {
    match supplied {
        Some(value) => value,
        None => fallback,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match supplied {
        Some(n) => if n != visible { Some(n) } else { None },
        None => None,
    },
))]
pub(crate) fn alias_mismatch(supplied: Option<usize>, visible: usize) -> Option<usize> {
    match supplied {
        Some(n) if n != visible => Some(n),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0@ == if name@ == "_valid_time"@ { "_valid_from"@ } else { "_system_from"@ },
    out.1@ == if name@ == "_valid_time"@ { "_valid_to"@ } else { "_system_to"@ },
))]
pub(crate) fn period_endpoints(name: &str) -> (&'static str, &'static str) {
    if name == "_valid_time" { ("_valid_from", "_valid_to") } else { ("_system_from", "_system_to") }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum MutationExtent { Erase, FromNow, Clamp }

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ExtentIssue { SystemTime, EraseExtent, InvalidRange }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out == Err(ExtentIssue::SystemTime)) <==> system,
    (out == Err(ExtentIssue::EraseExtent)) <==> (!system && erase && !default_valid),
    (out == Ok(MutationExtent::Erase)) <==> (!system && erase && default_valid),
    (out == Ok(MutationExtent::FromNow)) <==> (!system && !erase && default_valid),
    (out == Err(ExtentIssue::InvalidRange)) <==> (!system && !erase && !default_valid && point_or_between),
    (out == Ok(MutationExtent::Clamp)) <==> (!system && !erase && !default_valid && !point_or_between),
))]
pub(crate) fn mutation_extent(system: bool, erase: bool, default_valid: bool, point_or_between: bool) -> Result<MutationExtent, ExtentIssue> {
    if system { Err(ExtentIssue::SystemTime) }
    else if erase && !default_valid { Err(ExtentIssue::EraseExtent) }
    else if erase { Ok(MutationExtent::Erase) }
    else if default_valid { Ok(MutationExtent::FromNow) }
    else if point_or_between { Err(ExtentIssue::InvalidRange) }
    else { Ok(MutationExtent::Clamp) }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ClauseIssue { Portion, OpenEnd }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if dml { None } else if portion { Some(ClauseIssue::Portion) }
        else if open_end { Some(ClauseIssue::OpenEnd) } else { None },
))]
pub(crate) fn clause_issue(portion: bool, dml: bool, open_end: bool) -> Option<ClauseIssue> {
    if temporal_clause_admitted(portion, dml, open_end) { None }
    else if portion { Some(ClauseIssue::Portion) }
    else { Some(ClauseIssue::OpenEnd) }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum CteIssue { Columns, NotMaterialized }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if columns > 0 { Err(CteIssue::Columns) } else {
        match materialized { Some(false) => Err(CteIssue::NotMaterialized), Some(true) => Ok(true), None => Ok(false) }
    },
))]
pub(crate) fn cte_request(columns: usize, materialized: Option<bool>) -> Result<bool, CteIssue> {
    if columns > 0 { return Err(CteIssue::Columns); }
    match materialized {
        Some(false) => Err(CteIssue::NotMaterialized),
        Some(true) => Ok(true),
        None => Ok(false),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (captures == 0 && unit)))]
pub(crate) fn omit_unit_join(captures: usize, unit: bool) -> bool {
    captures == 0 && unit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (offset || fetch)))]
pub(crate) fn needs_limit(offset: bool, fetch: bool) -> bool {
    offset || fetch
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (query && stored)))]
pub(crate) fn include_basis(query: bool, stored: bool) -> bool {
    query && stored
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (query && period)))]
pub(crate) fn computed_period(query: bool, period: bool) -> bool {
    query && period
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (same_schema && direct)))]
pub(crate) fn identity_rename(same_schema: bool, direct: bool) -> bool {
    same_schema && direct
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!hidden && supplied)))]
pub(crate) fn consume_alias(hidden: bool, supplied: bool) -> bool {
    !hidden && supplied
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (finite && !negative)))]
pub(crate) fn hybrid_weight_valid(finite: bool, negative: bool) -> bool {
    finite && !negative
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!text_zero || !vector_zero)))]
pub(crate) fn hybrid_pair_valid(text_zero: bool, vector_zero: bool) -> bool {
    !text_zero || !vector_zero
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!explicit || listed)))]
pub(crate) fn keep_record_entry(explicit: bool, listed: bool) -> bool {
    !explicit || listed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!internal && !duplicate)))]
pub(crate) fn visible_name(internal: bool, duplicate: bool) -> bool {
    !internal && !duplicate
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!integrated && count > 0)))]
pub(crate) fn outer_order(integrated: bool, count: usize) -> bool {
    !integrated && count > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (query || count == 0)))]
pub(crate) fn alias_allowed(query: bool, count: usize) -> bool {
    query || count == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (empty && row_count == 1 && empty_row)))]
pub(crate) fn unit_values(empty: bool, row_count: usize, empty_row: bool) -> bool {
    empty && row_count == 1 && empty_row
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (width != expected)))]
pub(crate) fn row_width_differs(width: usize, expected: usize) -> bool {
    width != expected
}


#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if order.len() == 0 { None } else { Some(order) },
))]
pub(crate) fn nonempty_order<T>(order: &[T]) -> Option<&[T]> {
    if order.is_empty() { None } else { Some(order) }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn mutation_extents_preserve_error_priority_and_clamp_only_writes() {
    assert_eq!(mutation_extent(true, true, false, true), Err(ExtentIssue::SystemTime));
    assert_eq!(mutation_extent(false, true, false, true), Err(ExtentIssue::EraseExtent));
    assert_eq!(mutation_extent(false, true, true, false), Ok(MutationExtent::Erase));
    assert_eq!(mutation_extent(false, false, true, false), Ok(MutationExtent::FromNow));
    assert_eq!(mutation_extent(false, false, false, true), Err(ExtentIssue::InvalidRange));
    assert_eq!(mutation_extent(false, false, false, false), Ok(MutationExtent::Clamp));
    assert_eq!(clause_issue(true, false, true), Some(ClauseIssue::Portion));
    assert_eq!(clause_issue(true, true, true), None);
    assert_eq!(period_endpoints("_valid_time"), ("_valid_from", "_valid_to"));
    assert_eq!(period_endpoints("_system_time"), ("_system_from", "_system_to"));
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn query_shapes_preserve_order_counts_and_column_visibility() {
    assert_eq!(cte_request(1, Some(false)), Err(CteIssue::Columns));
    assert_eq!(cte_request(0, Some(false)), Err(CteIssue::NotMaterialized));
    assert_eq!(cte_request(0, None), Ok(false));
    assert_eq!(cte_request(0, Some(true)), Ok(true));
    assert_eq!(nonempty_order::<u8>(&[]), None);
    assert!(!outer_order(true, 1));
    assert!(outer_order(false, 1));
    assert!(needs_limit(true, false));
    assert!(unit_values(true, 1, true));
    assert!(!unit_values(true, 2, true));
    assert!(!omit_unit_join(1, true));
    assert!(row_width_differs(3, 2));
    assert!(keep_record_entry(false, false));
    assert!(!visible_name(false, true));
    assert!(!consume_alias(true, true));
    assert!(!alias_allowed(false, 1));
    assert_eq!(alias_mismatch(Some(2), 1), Some(2));
    assert!(!include_basis(false, true));
    assert!(!computed_period(false, true));
    assert!(!identity_rename(true, false));
    assert!(!hybrid_weight_valid(false, false));
    assert!(hybrid_pair_valid(true, false));
    assert_eq!(supplied_or(Some(0), 1), 0);
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires index < count,
    ensures
        out.0 <==> index + 1 == count,
        out.1 == if index + 1 == count { order } else { None },
))]
pub(crate) fn tail_order<T>(index: usize, count: usize, order: Option<T>) -> (bool, Option<T>) {
    let last = index + 1 == count;
    (last, if last { order } else { None })
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) enum GroupLabel<T> {
    Named(T),
    Generated(usize),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires index < usize::MAX,
    ensures
        label matches Some(name) ==> out == GroupLabel::Named(name),
        label is None ==> (out matches GroupLabel::Generated(i) && i == index + 1),
))]
pub(crate) fn group_label<T>(label: Option<T>, index: usize) -> GroupLabel<T> {
    match label {
        Some(name) => GroupLabel::Named(name),
        None => GroupLabel::Generated(index + 1),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    position is None ==> out == usize::MAX,
    position matches Some(i) ==> out == i,
))]
pub(crate) fn group_position(position: Option<usize>) -> usize {
    match position {
        Some(i) => i,
        None => usize::MAX,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if enabled { Some(schema) } else { None },
))]
pub(crate) fn grouped_source<T>(enabled: bool, schema: T) -> Option<T> {
    if enabled { Some(schema) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if width == 0 { qualifier } else { None },
))]
pub(crate) fn missing_qualifier<T>(qualifier: Option<T>, width: usize) -> Option<T> {
    if width == 0 { qualifier } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    rename matches Some(name) ==> out == Some(name),
    rename is None ==> out == if unnamed { None } else { Some(original) },
))]
pub(crate) fn wildcard_label<T>(rename: Option<T>, unnamed: bool, original: T) -> Option<T> {
    match rename {
        Some(name) => Some(name),
        None if unnamed => None,
        None => Some(original),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if alias@ == target@ { Some(value) } else { None },
))]
pub(crate) fn matching_alias<T>(alias: &str, target: &str, value: T) -> Option<T> {
    if alias == target { Some(value) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !has_with,))]
pub(crate) fn nested_query_allowed(has_with: bool) -> bool {
    !has_with
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum CommonSides {
    Left,
    Right,
    Both,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Both <==> full,
    out is Left <==> !full && right,
    out is Right <==> !full && !right,
))]
pub(crate) fn common_sides(right: bool, full: bool) -> CommonSides {
    if full { CommonSides::Both } else if right { CommonSides::Left } else { CommonSides::Right }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if count == 0 { None } else if preserve { Some(left) } else { Some(inner) },
))]
pub(crate) fn captured_join<T>(count: usize, preserve: bool, left: T, inner: T) -> Option<T> {
    if count == 0 { None } else if preserve { Some(left) } else { Some(inner) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires !(inner && keep_left) && !(inner && keep_right) && !(keep_left && keep_right),
    ensures
        inner ==> out == Some((left, right, plain, false)),
        keep_left ==> out == Some((left, right, outer, false)),
        keep_right ==> out == Some((right, left, outer, true)),
        out is None <==> !inner && !keep_left && !keep_right,
))]
pub(crate) fn correlated_inputs<T, K>(
    inner: bool, keep_left: bool, keep_right: bool, left: T, right: T, plain: K, outer: K,
) -> Option<(T, T, K, bool)> {
    if inner {
        Some((left, right, plain, false))
    } else if keep_left {
        Some((left, right, outer, false))
    } else if keep_right {
        Some((right, left, outer, true))
    } else {
        None
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires count == 0 ==> call_requires(subquery, ()),
    ensures
        count > 0 ==> out,
        count == 0 ==> call_ensures(subquery, (), out),
))]
pub(crate) fn correlate_on<F: FnOnce() -> bool>(count: usize, subquery: F) -> bool {
    count != 0 || subquery()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> aliased && !quoted && (name@ == "generate_series"@ || name@ == "range"@),
))]
pub(crate) fn series_table(aliased: bool, quoted: bool, name: &str) -> bool {
    aliased && !quoted && (name == "generate_series" || name == "range")
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@ == if series { "_genseries"@ } else { "_unnest"@ },
))]
pub(crate) fn default_element_name(series: bool) -> &'static str {
    if series { "_genseries" } else { "_unnest" }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == if search { Some(args) } else { None },
    out.1 <==> nearest,
))]
pub(crate) fn rank_filters<T>(search: bool, nearest: bool, args: T) -> (Option<T>, bool) {
    (if search { Some(args) } else { None }, nearest)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(base, ()), call_requires(alias, ()),
    ensures if query { call_ensures(base, (), out) } else { call_ensures(alias, (), out) },
))]
pub(crate) fn scan_qualifier<T, B: FnOnce() -> T, A: FnOnce() -> T>(query: bool, base: B, alias: A) -> T {
    if query { base() } else { alias() }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn pipeline_order_aliases_and_correlated_joins_preserve_direction() {
    assert_eq!(tail_order(0, 2, Some(7)), (false, None));
    assert_eq!(tail_order(1, 2, Some(7)), (true, Some(7)));
    assert_eq!(wildcard_label(Some("new"), true, "old"), Some("new"));
    assert_eq!(wildcard_label(None, true, "old"), None);
    assert_eq!(correlated_inputs(false, false, true, 1, 2, 3, 4), Some((2, 1, 4, true)));
    assert_eq!(correlated_inputs(false, false, false, 1, 2, 3, 4), None);
    assert_eq!(captured_join(0, true, 1, 2), None);
    assert!(correlate_on(1, || false));
    assert!(!series_table(true, true, "range"));
    assert!(series_table(true, false, "generate_series"));
    assert_eq!(rank_filters(false, true, 5), (None, true));
}
