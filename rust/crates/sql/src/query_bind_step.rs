//! Pure SQL query-binding, CTE-materialization, wildcard, lateral-join, temporal-clause,
//! and ranked-table decision steps carved from `sql::bind::query`.
//!
//! `verification/verus/w10_plsx_steps` mounts this file and `rust/crates/sql` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Placement of `DISTINCT` relative to `ORDER BY` in `select_projection`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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
