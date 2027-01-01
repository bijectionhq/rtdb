//! Pure statement-preparation, stack-growth, cache-sharing, decimal-layout, parameter-binding,
//! rebind-dispatch, and memory-bound state machines carved from `session::statement`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const DEEP_SOURCE_BYTES: usize = 4096;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const PARAM_RESERVE_STEP: usize = 1024;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const SOURCE_ADMIT_OVERHEAD: usize = 256;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const TABLE_ENTRY_OVERHEAD: usize = 128;

/// Decision for one parameter slot during `prepare_typed_parsed_at`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TypedHintAction {
    InsertDeclared,
    InsertUtf8Untyped,
    LeaveUndeclared,
}

/// Outcome of recording catalog lookups while binding a write in `bind_write`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BindWriteOutcome {
    RecordTables,
    PropagateBindError,
    UnreadableTableError,
}

/// Dispatch decision after a shared-plan cache miss attempts `plan_for_sharing`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SharedPlanMissAction {
    InsertAndReturn,
    ReturnNone,
    PropagateError,
}

/// Trace attribute tag for a shared-plan hit vs replan in `PreparedSql::rebind`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RebindSharedPath {
    SharedReplan,
    SharedHit,
}

/// The width of a signed integer that an argument is cast to.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum IntegerWidth {
    I8,
    I16,
    I32,
    I64,
}

/// An integer at the width that it was cast to.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NarrowInteger {
    I8(i8),
    I16(i16),
    I32(i32),
    I64(i64),
}

/// The same number at `width`, or none where that width cannot hold it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(NarrowInteger::I8(cast)) ==> width is I8 && cast as int == value as int,
    out matches Some(NarrowInteger::I16(cast)) ==> width is I16 && cast as int == value as int,
    out matches Some(NarrowInteger::I32(cast)) ==> width is I32 && cast as int == value as int,
    out matches Some(NarrowInteger::I64(cast)) ==> width is I64 && cast as int == value as int,
    out is None <==> match width {
        IntegerWidth::I8 => value < -0x80 || value > 0x7f,
        IntegerWidth::I16 => value < -0x8000 || value > 0x7fff,
        IntegerWidth::I32 => value < -0x8000_0000 || value > 0x7fff_ffff,
        IntegerWidth::I64 => false,
    },
))]
pub(crate) fn narrow_integer(value: i64, width: IntegerWidth) -> Option<NarrowInteger> {
    match width {
        IntegerWidth::I8 => if value < -0x80 || value > 0x7f { None } else { Some(NarrowInteger::I8(value as i8)) },
        IntegerWidth::I16 => if value < -0x8000 || value > 0x7fff { None } else { Some(NarrowInteger::I16(value as i16)) },
        IntegerWidth::I32 => if value < -0x8000_0000 || value > 0x7fff_ffff { None } else { Some(NarrowInteger::I32(value as i32)) },
        IntegerWidth::I64 => Some(NarrowInteger::I64(value)),
    }
}

/// Whether `deep` grows a dedicated 64 MiB stack for large SQL sources (`>= 4096` bytes).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> source_len >= DEEP_SOURCE_BYTES,
))]
pub(crate) fn needs_deep_stack(source_len: usize) -> bool {
    source_len >= DEEP_SOURCE_BYTES
}

/// Whether a prepared statement may participate in the node's shared plan cache.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (is_query && !is_explain),
))]
pub(crate) fn statement_is_shareable(is_query: bool, is_explain: bool) -> bool {
    is_query && !is_explain
}

/// Whether `prepare_typed_parsed_at` takes the DML-without-RETURNING fast path.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (is_dml && !has_returning),
))]
pub(crate) fn typed_prepare_skips_hints(is_dml: bool, has_returning: bool) -> bool {
    is_dml && !has_returning
}

/// Chooses how one parameter slot is populated from optional client hints.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is InsertDeclared <==> has_hint,
    out is InsertUtf8Untyped <==> (!has_hint && resolve_result_schema),
    out is LeaveUndeclared <==> (!has_hint && !resolve_result_schema),
))]
pub(crate) fn typed_hint_action(has_hint: bool, resolve_result_schema: bool) -> TypedHintAction {
    if has_hint {
        TypedHintAction::InsertDeclared
    } else if resolve_result_schema {
        TypedHintAction::InsertUtf8Untyped
    } else {
        TypedHintAction::LeaveUndeclared
    }
}

/// Whether DML preparation inspects notices and returning schema immediately.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (dml_notices || has_returning),
))]
pub(crate) fn dml_collects_returning(dml_notices: bool, has_returning: bool) -> bool {
    dml_notices || has_returning
}

/// Whether a parsed batch contains exactly one SQL statement.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> count == 1,
))]
pub(crate) fn exact_single_statement(count: usize) -> bool {
    count == 1
}

/// Whether `binding_parameter_type` adopts the runtime argument's decimal layout over the declared type.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (is_bound_layout && declared_is_decimal && argument_is_decimal),
))]
pub(crate) fn uses_bound_decimal_layout(
    is_bound_layout: bool,
    declared_is_decimal: bool,
    argument_is_decimal: bool,
) -> bool {
    is_bound_layout && declared_is_decimal && argument_is_decimal
}

/// Checks the structural header predicates of `PreparedSql::binds_to`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (
        search_path_eq
        && tz_eq
        && series_eq
        && declared_len as int + undeclared_count as int == bound_len as int
    ),
))]
pub(crate) fn binds_to_header_matches(
    search_path_eq: bool,
    tz_eq: bool,
    series_eq: bool,
    declared_len: usize,
    undeclared_count: usize,
    bound_len: usize,
) -> bool {
    if !search_path_eq || !tz_eq || !series_eq {
        return false;
    }
    if declared_len > usize::MAX - undeclared_count {
        return false;
    }
    declared_len + undeclared_count == bound_len
}

/// Whether supplied argument count matches the prepared statement's parameter count.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> given == expected,
))]
pub(crate) fn argument_count_matches(given: usize, expected: usize) -> bool {
    given == expected
}

/// Whether `open_arrow` can run the zero-copy parameter-projection fast path.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (columnar && !has_claim && declared_params_empty && is_param_projection),
))]
pub(crate) fn parameter_projection_fast_path(
    columnar: bool,
    has_claim: bool,
    declared_params_empty: bool,
    is_param_projection: bool,
) -> bool {
    columnar && !has_claim && declared_params_empty && is_param_projection
}

/// Whether `try_open_parameter_projection` may attempt the parameter-projection fast path.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (projects_params && declared_params_empty && num_rows != 0 && types_len == param_count),
))]
pub(crate) fn try_param_projection_eligible(
    projects_params: bool,
    declared_params_empty: bool,
    num_rows: usize,
    types_len: usize,
    param_count: usize,
) -> bool {
    projects_params && declared_params_empty && num_rows != 0 && types_len == param_count
}

/// Decides `bind_write`'s outcome from whether `RecordingCatalog` captured lookups and whether binding succeeded.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is RecordTables <==> has_lookups,
    out is PropagateBindError <==> (!has_lookups && !bound_ok),
    out is UnreadableTableError <==> (!has_lookups && bound_ok),
))]
pub(crate) fn bind_write_outcome(has_lookups: bool, bound_ok: bool) -> BindWriteOutcome {
    if has_lookups {
        BindWriteOutcome::RecordTables
    } else if !bound_ok {
        BindWriteOutcome::PropagateBindError
    } else {
        BindWriteOutcome::UnreadableTableError
    }
}

/// Decides how `shared_plan` reacts to `plan_for_sharing`'s result (declining only on non-query or memory exhaustion).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is InsertAndReturn <==> ok_some,
    out is ReturnNone <==> (!ok_some && (ok_none || err_memory_exhausted)),
    out is PropagateError <==> (!ok_some && !ok_none && !err_memory_exhausted),
))]
pub(crate) fn shared_plan_miss_action(
    ok_some: bool,
    ok_none: bool,
    err_memory_exhausted: bool,
) -> SharedPlanMissAction {
    if ok_some {
        SharedPlanMissAction::InsertAndReturn
    } else if ok_none || err_memory_exhausted {
        SharedPlanMissAction::ReturnNone
    } else {
        SharedPlanMissAction::PropagateError
    }
}

/// Selects the trace path attribute for a shared plan returned by `rebind`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is SharedReplan <==> replanned,
    out is SharedHit <==> !replanned,
))]
pub(crate) fn rebind_shared_path(replanned: bool) -> RebindSharedPath {
    if replanned {
        RebindSharedPath::SharedReplan
    } else {
        RebindSharedPath::SharedHit
    }
}

/// Whether a cached plan can be reused against the current catalog snapshot.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (lookups_match && stats_match),
))]
pub(crate) fn kept_plan_reusable(lookups_match: bool, stats_match: bool) -> bool {
    lookups_match && stats_match
}

/// Computes `count * 1024 + 1024` for parameter slot reservation during preparation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(bytes) ==> bytes as int == (count as int) * PARAM_RESERVE_STEP as int + PARAM_RESERVE_STEP as int,
    out is None <==> ((count as int) * PARAM_RESERVE_STEP as int + PARAM_RESERVE_STEP as int > usize::MAX as int),
))]
pub(crate) fn parameter_reserve_base_bytes(count: usize) -> Option<usize> {
    if count > usize::MAX / PARAM_RESERVE_STEP {
        return None;
    }
    let scaled = count * PARAM_RESERVE_STEP;
    if scaled > usize::MAX - PARAM_RESERVE_STEP {
        return None;
    }
    Some(scaled + PARAM_RESERVE_STEP)
}

/// Computes `source_len + 256` for source text admission in `admit_source`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(bytes) ==> bytes as int == source_len as int + SOURCE_ADMIT_OVERHEAD as int,
    out is None <==> (source_len as int + SOURCE_ADMIT_OVERHEAD as int > usize::MAX as int),
))]
pub(crate) fn source_admit_bytes(source_len: usize) -> Option<usize> {
    if source_len > usize::MAX - SOURCE_ADMIT_OVERHEAD {
        None
    } else {
        Some(source_len + SOURCE_ADMIT_OVERHEAD)
    }
}

/// Adds one reached table entry's retained bytes `schema_cap + table_cap + 128` to `acc`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(bytes) ==> bytes as int == acc as int + schema_cap as int + table_cap as int + TABLE_ENTRY_OVERHEAD as int,
    out is None <==> (acc as int + schema_cap as int + table_cap as int + TABLE_ENTRY_OVERHEAD as int > usize::MAX as int),
))]
pub(crate) fn table_entry_retained_bytes(
    acc: usize,
    schema_cap: usize,
    table_cap: usize,
) -> Option<usize> {
    if acc > usize::MAX - schema_cap {
        return None;
    }
    let a = acc + schema_cap;
    if a > usize::MAX - table_cap {
        return None;
    }
    let b = a + table_cap;
    if b > usize::MAX - TABLE_ENTRY_OVERHEAD {
        return None;
    }
    Some(b + TABLE_ENTRY_OVERHEAD)
}

/// Computes `max_index + 1` for allocating the settings parameter slice in `arrow_execution_settings`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(width) ==> width as int == max_index as int + 1,
    out is None <==> max_index == usize::MAX,
))]
pub(crate) fn arrow_settings_width(max_index: usize) -> Option<usize> {
    if max_index == usize::MAX {
        None
    } else {
        Some(max_index + 1)
    }
}

/// Whether `cast_arrow_timestamp` can handle an incoming Arrow cell directly.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (meta_empty && supported_arrow_type),
))]
pub(crate) fn cast_timestamp_eligible(meta_empty: bool, supported_arrow_type: bool) -> bool {
    meta_empty && supported_arrow_type
}

#[cfg(test)]
#[test]
fn an_integer_is_cast_only_to_a_width_that_holds_it() {
    assert_eq!(narrow_integer(-128, IntegerWidth::I8), Some(NarrowInteger::I8(i8::MIN)));
    assert_eq!(narrow_integer(128, IntegerWidth::I8), None);
    assert_eq!(narrow_integer(i64::from(i16::MAX), IntegerWidth::I16), Some(NarrowInteger::I16(i16::MAX)));
    assert_eq!(narrow_integer(i64::from(i16::MIN) - 1, IntegerWidth::I16), None);
    assert_eq!(narrow_integer(i64::from(i32::MIN), IntegerWidth::I32), Some(NarrowInteger::I32(i32::MIN)));
    assert_eq!(narrow_integer(i64::from(i32::MAX) + 1, IntegerWidth::I32), None);
    assert_eq!(narrow_integer(i64::MIN, IntegerWidth::I64), Some(NarrowInteger::I64(i64::MIN)));
}
