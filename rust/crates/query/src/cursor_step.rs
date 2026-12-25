//! Pure cursor-lifecycle, batch-slicing, parameter-projection eligibility, dependency-staleness,
//! and memory-reservation state machines carved from `query::cursor`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const PARAMETER_PROJECTION_RETENTION_SLACK: usize = 4096;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const ROW_INVENTORY_STEP_BYTES: usize = 256;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const COPY_CELL_FIXED_OVERHEAD: usize = 512;

/// Lifecycle phase of a `QueryCursor`'s underlying position.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum CursorPhase {
    At,
    Complete,
    Lost,
}

/// Decision at the start of a consuming pull on `QueryCursor`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum PullBegin {
    Consume,
    Finished,
    AlreadyLost,
}

/// Output batching strategy for an opened column cursor.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum RowBatchMode {
    WrapRowBatched,
    Limited(usize),
    Unbounded,
}

/// Result of slicing a batch window in `RowBatchedColumns::next_batch`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct BatchSlice {
    pub(crate) count: usize,
    pub(crate) next_offset: usize,
    pub(crate) has_more: bool,
}

/// Result of slicing a batch window in `ColumnOutput::next`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct ColumnSlice {
    pub(crate) count: usize,
    pub(crate) whole_batch: bool,
    pub(crate) next_offset: usize,
    pub(crate) has_more: bool,
}

/// Validation outcome for a prepared table dependency against the live catalog.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum DependencyVerdict {
    Valid,
    SkipEmpty,
    MissingTable,
    ChangedSchema,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn min_usize(a: usize, b: usize) -> usize {
    if a <= b { a } else { b }
}

pub(crate) open spec fn max_usize(a: usize, b: usize) -> usize {
    if a >= b { a } else { b }
}

pub(crate) open spec fn sat_add_usize(a: usize, b: usize) -> usize {
    if a as int + b as int > usize::MAX as int {
        usize::MAX
    } else {
        (a as int + b as int) as usize
    }
}

pub(crate) open spec fn sat_double_plus_slack(visible: usize) -> usize {
    let doubled: int = (visible as int) * 2;
    let clamped: usize = if doubled > usize::MAX as int { usize::MAX } else { doubled as usize };
    sat_add_usize(clamped, PARAMETER_PROJECTION_RETENTION_SLACK)
}

} // verus!

/// Decides how `QueryCursor::next_batch_with` enters a consuming pull from its current phase.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Consume <==> phase is At,
    out is Finished <==> phase is Complete,
    out is AlreadyLost <==> phase is Lost,
))]
pub(crate) fn cursor_pull_begin(phase: CursorPhase) -> PullBegin {
    match phase {
        CursorPhase::At => PullBegin::Consume,
        CursorPhase::Complete => PullBegin::Finished,
        CursorPhase::Lost => PullBegin::AlreadyLost,
    }
}

/// Transitions `QueryCursor`'s phase after a pull settles; a failure always enters `Lost`,
/// and success returns to `At` only when the input was still held and yielded a batch.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Lost <==> !ok,
    out is At <==> (ok && had_input && has_batch),
    out is Complete <==> (ok && !(had_input && has_batch)),
))]
pub(crate) fn cursor_pull_settle(had_input: bool, has_batch: bool, ok: bool) -> CursorPhase {
    if !ok {
        CursorPhase::Lost
    } else if had_input && has_batch {
        CursorPhase::At
    } else {
        CursorPhase::Complete
    }
}

/// Releases an active cursor input into `Lost`, leaving `Complete` and `Lost` unchanged.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    phase is At ==> out is Lost,
    phase is Complete ==> out is Complete,
    phase is Lost ==> out is Lost,
))]
pub(crate) fn cursor_release_phase(phase: CursorPhase) -> CursorPhase {
    match phase {
        CursorPhase::At => CursorPhase::Lost,
        CursorPhase::Complete => CursorPhase::Complete,
        CursorPhase::Lost => CursorPhase::Lost,
    }
}

/// Chooses the column output batching mode for an opened plan.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is WrapRowBatched <==> (fill_row_batches || plan_fill),
    out == RowBatchMode::Limited(batch_rows) <==> (!(fill_row_batches || plan_fill) && plan_limit),
    out is Unbounded <==> (!(fill_row_batches || plan_fill) && !plan_limit),
))]
pub(crate) fn row_batch_mode(
    fill_row_batches: bool,
    plan_fill: bool,
    plan_limit: bool,
    batch_rows: usize,
) -> RowBatchMode {
    if fill_row_batches || plan_fill {
        RowBatchMode::WrapRowBatched
    } else if plan_limit {
        RowBatchMode::Limited(batch_rows)
    } else {
        RowBatchMode::Unbounded
    }
}

/// Whether `RowBatchedColumns` can return a freshly fetched batch directly without copying spans.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (filled_rows == 0 && batch_len == limit),
))]
pub(crate) fn row_batch_passthrough(filled_rows: usize, batch_len: usize, limit: usize) -> bool {
    filled_rows == 0 && batch_len == limit
}

/// Advances one slice window inside `RowBatchedColumns::next_batch`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        offset <= batch_len,
        filled_rows <= limit,
    ensures
        out.count == min_usize((batch_len - offset) as usize, (limit - filled_rows) as usize),
        out.next_offset == offset + out.count,
        out.next_offset <= batch_len,
        out.has_more <==> out.next_offset < batch_len,
))]
pub(crate) fn batch_slice_step(
    batch_len: usize,
    offset: usize,
    limit: usize,
    filled_rows: usize,
) -> BatchSlice {
    let available = batch_len - offset;
    let remaining = limit - filled_rows;
    let count = if available <= remaining { available } else { remaining };
    let next_offset = offset + count;
    BatchSlice {
        count,
        next_offset,
        has_more: next_offset < batch_len,
    }
}

/// Advances one slice window inside `ColumnOutput::next`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        offset <= num_rows,
    ensures
        out.count == min_usize((num_rows - offset) as usize, limit),
        out.whole_batch <==> out.count == num_rows,
        out.next_offset == offset + out.count,
        out.next_offset <= num_rows,
        out.has_more <==> out.next_offset < num_rows,
))]
pub(crate) fn column_output_slice_step(num_rows: usize, offset: usize, limit: usize) -> ColumnSlice {
    let available = num_rows - offset;
    let count = if available <= limit { available } else { limit };
    let next_offset = offset + count;
    ColumnSlice {
        count,
        whole_batch: count == num_rows,
        next_offset,
        has_more: next_offset < num_rows,
    }
}

/// Computes the clamped end index of a page slice over an `ExplainPlan` report's rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <= total,
    (offset as int + limit as int <= total as int) ==> out as int == offset as int + limit as int,
    (offset as int + limit as int > total as int) ==> out == total,
))]
pub(crate) fn plan_rows_page_end(offset: usize, limit: usize, total: usize) -> usize {
    if offset > usize::MAX - limit {
        total
    } else {
        let sum = offset + limit;
        if sum < total { sum } else { total }
    }
}

/// Whether a prepared query can enter the parameter-projection fast path structurally.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (is_rows_output && default_settings && required_parameter_count != 0),
))]
pub(crate) fn parameter_projection_eligible(
    is_rows_output: bool,
    default_settings: bool,
    required_parameter_count: usize,
) -> bool {
    is_rows_output && default_settings && required_parameter_count != 0
}

/// Whether an incoming Arrow parameter batch matches the parameter-projection shape.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (num_rows != 0 && num_columns == types_len && required_parameter_count == types_len),
))]
pub(crate) fn parameter_projection_batch_ready(
    num_rows: usize,
    num_columns: usize,
    types_len: usize,
    required_parameter_count: usize,
) -> bool {
    num_rows != 0 && num_columns == types_len && required_parameter_count == types_len
}

/// Whether a parameter array layout may lend a zero-copy view rather than copying cell bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (!has_nulls && !is_bool && !is_nested),
))]
pub(crate) fn parameter_view_allowed(has_nulls: bool, is_bool: bool, is_nested: bool) -> bool {
    !has_nulls && !is_bool && !is_nested
}

/// Whether lending `backing` bytes for a single-row view stays within the retention slack bound.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (backing <= PARAMETER_PROJECTION_RETENTION_SLACK
        || (visible matches Some(v) && backing <= sat_double_plus_slack(v))),
))]
pub(crate) fn parameter_backing_lends_view(backing: usize, visible: Option<usize>) -> bool {
    if backing <= PARAMETER_PROJECTION_RETENTION_SLACK {
        return true;
    }
    match visible {
        Some(v) => {
            let doubled = if v > usize::MAX / 2 { usize::MAX } else { v * 2 };
            let limit = if doubled > usize::MAX - PARAMETER_PROJECTION_RETENTION_SLACK {
                usize::MAX
            } else {
                doubled + PARAMETER_PROJECTION_RETENTION_SLACK
            };
            backing <= limit
        }
        None => false,
    }
}

/// Whether supplied parameter count satisfies the prepared plan's required parameter count.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> given >= required,
))]
pub(crate) fn parameters_sufficient(given: usize, required: usize) -> bool {
    given >= required
}

/// Computes the required parameter count as the maximum of lexical, relation, and settings counts.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == max_usize(lexical, max_usize(relation, settings)),
    out >= lexical && out >= relation && out >= settings,
))]
pub(crate) fn required_parameter_count(lexical: usize, relation: usize, settings: usize) -> usize {
    let rs = if relation >= settings { relation } else { settings };
    if lexical >= rs { lexical } else { rs }
}

/// Checks a prepared table dependency against the execution snapshot's live catalog entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is SkipEmpty <==> (!found && oid_none_and_empty),
    out is MissingTable <==> (!found && !oid_none_and_empty),
    out is ChangedSchema <==> (found && !reads_as_match),
    out is Valid <==> (found && reads_as_match),
))]
pub(crate) fn dependency_verdict(
    found: bool,
    oid_none_and_empty: bool,
    reads_as_match: bool,
) -> DependencyVerdict {
    if !found {
        if oid_none_and_empty {
            DependencyVerdict::SkipEmpty
        } else {
            DependencyVerdict::MissingTable
        }
    } else if !reads_as_match {
        DependencyVerdict::ChangedSchema
    } else {
        DependencyVerdict::Valid
    }
}

/// Computes the plan reservation `relation_bound * 2 + settings_bytes` with overflow rejection.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(total) ==> total as int == (relation_bound as int) * 2 + settings_bytes as int,
    out is None <==> ((relation_bound as int) * 2 + settings_bytes as int > usize::MAX as int),
))]
pub(crate) fn checked_plan_reserve_bytes(
    relation_bound: usize,
    settings_bytes: usize,
) -> Option<usize> {
    if relation_bound > usize::MAX / 2 {
        return None;
    }
    let doubled = relation_bound * 2;
    if doubled > usize::MAX - settings_bytes {
        return None;
    }
    Some(doubled + settings_bytes)
}

/// Computes the output batch inventory reservation `(source_count + 1) * 256 + 256`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(total) ==> total as int == (source_count as int + 1) * ROW_INVENTORY_STEP_BYTES as int + ROW_INVENTORY_STEP_BYTES as int,
    out is None <==> ((source_count as int + 1) * ROW_INVENTORY_STEP_BYTES as int + ROW_INVENTORY_STEP_BYTES as int > usize::MAX as int),
))]
pub(crate) fn checked_row_inventory_bytes(source_count: usize) -> Option<usize> {
    if source_count == usize::MAX {
        return None;
    }
    let next = source_count + 1;
    if next > usize::MAX / ROW_INVENTORY_STEP_BYTES {
        return None;
    }
    let scaled = next * ROW_INVENTORY_STEP_BYTES;
    if scaled > usize::MAX - ROW_INVENTORY_STEP_BYTES {
        return None;
    }
    Some(scaled + ROW_INVENTORY_STEP_BYTES)
}

/// Computes the scratch bound `cell_bytes * 2 + field_size * 8 + 512` for copying one parameter cell.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(total) ==> total as int == (cell_bytes as int) * 2 + (field_size as int) * 8 + COPY_CELL_FIXED_OVERHEAD as int,
    out is None <==> ((cell_bytes as int) * 2 + (field_size as int) * 8 + COPY_CELL_FIXED_OVERHEAD as int > usize::MAX as int),
))]
pub(crate) fn checked_copy_cell_bound(cell_bytes: usize, field_size: usize) -> Option<usize> {
    if cell_bytes > usize::MAX / 2 {
        return None;
    }
    let c2 = cell_bytes * 2;
    if field_size > usize::MAX / 8 {
        return None;
    }
    let f8 = field_size * 8;
    if c2 > usize::MAX - f8 {
        return None;
    }
    let sum = c2 + f8;
    if sum > usize::MAX - COPY_CELL_FIXED_OVERHEAD {
        return None;
    }
    Some(sum + COPY_CELL_FIXED_OVERHEAD)
}

/// Adds one value parameter's type-emission allowance `value_bytes * 16` to `acc`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(total) ==> total as int == acc as int + (value_bytes as int) * 16,
    out is None <==> (acc as int + (value_bytes as int) * 16 > usize::MAX as int),
))]
pub(crate) fn checked_param_value_bound(acc: usize, value_bytes: usize) -> Option<usize> {
    if value_bytes > usize::MAX / 16 {
        return None;
    }
    let scaled = value_bytes * 16;
    if acc > usize::MAX - scaled {
        return None;
    }
    Some(acc + scaled)
}

/// Adds one Arrow parameter type's emission allowance `ty_bytes * 8` to `acc`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(total) ==> total as int == acc as int + (ty_bytes as int) * 8,
    out is None <==> (acc as int + (ty_bytes as int) * 8 > usize::MAX as int),
))]
pub(crate) fn checked_param_type_bound(acc: usize, ty_bytes: usize) -> Option<usize> {
    if ty_bytes > usize::MAX / 8 {
        return None;
    }
    let scaled = ty_bytes * 8;
    if acc > usize::MAX - scaled {
        return None;
    }
    Some(acc + scaled)
}

/// Whether retained owned row bytes fit within the caller's memory reservation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> retained <= reserved,
))]
pub(crate) fn owned_rows_fit_reservation(retained: usize, reserved: usize) -> bool {
    retained <= reserved
}
