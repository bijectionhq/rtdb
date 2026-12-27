//! Pure verified decision steps and state machines for `sql::bind`.
//!
//! Covers transaction-scoped catalog routing, explain plan-only mode, setting
//! value directness and parameter counting, `CREATE TABLE` column constraint
//! validation, primary-key placement, vector-index column rules, `RECORDS` temporal
//! clause admission, `INSERT` width validation, and 1-based SQL ordinal conversion.
//!
//! `verification/verus/w12_qtqtls_steps` mounts this file and `rust/crates/sql` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How `TransactionCatalog` routes a database lookup.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum CatalogScopeAction {
    ForwardToDefault,
    EmptyOutOfScope,
}

/// Validation verdict for one `CREATE TABLE` column declaration.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum CreateColumnVerdict {
    Valid,
    NullableKey,
    NotNullUnsupported,
    DuplicateColumn,
    InternalColumn,
}

/// Validation verdict for `CREATE VECTOR INDEX` column and partition declarations.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum VectorIndexColsVerdict {
    Valid,
    RequiresSingleColumn,
    InternalColumn,
    InvalidPartitionColumns,
}

/// Routes `TransactionCatalog` lookups to the default database or returns empty.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        same_as_default ==> (action is ForwardToDefault),
        !same_as_default ==> (action is EmptyOutOfScope),
))]
pub(crate) fn transaction_catalog_action(same_as_default: bool) -> CatalogScopeAction {
    if same_as_default {
        CatalogScopeAction::ForwardToDefault
    } else {
        CatalogScopeAction::EmptyOutOfScope
    }
}

/// Whether a statement is `EXPLAIN` (plan-only, without `ANALYZE`).
#[cfg_attr(verus_keep_ghost, verus_spec(plan_only =>
    ensures
        plan_only <==> (is_explain && !analyze),
))]
pub(crate) fn explain_is_plan_only(is_explain: bool, analyze: bool) -> bool {
    is_explain && !analyze
}

/// Whether a setting expression with `effect_arg_count` hoisted effect arguments may be resolved directly.
#[cfg_attr(verus_keep_ghost, verus_spec(direct =>
    ensures
        direct <==> (effect_arg_count == 0),
))]
pub(crate) fn setting_value_is_direct(effect_arg_count: usize) -> bool {
    effect_arg_count == 0
}

/// Updates the maximum parameter count needed to cover `param_index` (`max(current, param_index + 1)` saturating).
#[cfg_attr(verus_keep_ghost, verus_spec(next =>
    ensures
        next >= current,
        (param_index < usize::MAX) ==> (next >= param_index + 1),
        (param_index < usize::MAX) ==> (next == if param_index + 1 >= current { (param_index + 1) as usize } else { current }),
        (param_index == usize::MAX) ==> (next == usize::MAX),
))]
pub(crate) fn setting_next_parameter_count(current: usize, param_index: usize) -> usize {
    let needed = if param_index < usize::MAX {
        param_index + 1
    } else {
        usize::MAX
    };
    if needed >= current { needed } else { current }
}

/// A key implies NOT NULL and refuses an explicitly nullable column before checking its name.
#[cfg_attr(verus_keep_ghost, verus_spec(verdict => ensures
    verdict == if keyed && nullable == Some(true) {
        CreateColumnVerdict::NullableKey
    } else if !keyed && nullable == Some(false) {
        CreateColumnVerdict::NotNullUnsupported
    } else if duplicate {
        CreateColumnVerdict::DuplicateColumn
    } else if starts_with_underscore && !is_id {
        CreateColumnVerdict::InternalColumn
    } else {
        CreateColumnVerdict::Valid
    },
))]
pub(crate) fn create_table_column_verdict(
    nullable: Option<bool>,
    keyed: bool,
    is_id: bool,
    duplicate: bool,
    starts_with_underscore: bool,
) -> CreateColumnVerdict {
    if keyed && nullable == Some(true) {
        CreateColumnVerdict::NullableKey
    } else if !keyed && nullable == Some(false) {
        CreateColumnVerdict::NotNullUnsupported
    } else if duplicate {
        CreateColumnVerdict::DuplicateColumn
    } else if starts_with_underscore && !is_id {
        CreateColumnVerdict::InternalColumn
    } else {
        CreateColumnVerdict::Valid
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum PrimaryKey<T> {
    NativeId,
    Derived(Vec<T>),
    InvalidColumns,
    ConflictingId,
    UnkeyedPlacement,
}

/// A derived identity keeps every key component in declaration order and determines placement.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is NativeId <==> (key@.len() == 0 || (valid && id_only)),
    out is InvalidColumns <==> (key@.len() > 0 && !valid),
    out is ConflictingId <==> (key@.len() > 0 && valid && !id_only && declares_id),
    out is UnkeyedPlacement <==> (key@.len() > 0 && valid && !id_only && !declares_id && !covers_placement),
    out == PrimaryKey::Derived(key) <==> (key@.len() > 0 && valid && !id_only && !declares_id && covers_placement),
))]
pub(crate) fn primary_key_step<T>(
    key: Vec<T>, valid: bool, id_only: bool, declares_id: bool, covers_placement: bool,
) -> PrimaryKey<T> {
    if key.is_empty() { return PrimaryKey::NativeId; }
    if !valid { return PrimaryKey::InvalidColumns; }
    if id_only { return PrimaryKey::NativeId; }
    if declares_id { return PrimaryKey::ConflictingId; }
    if !covers_placement { return PrimaryKey::UnkeyedPlacement; }
    PrimaryKey::Derived(key)
}

/// Validates `CREATE VECTOR INDEX` column count, internal-name rules, and partition-column distinctness.
#[cfg_attr(verus_keep_ghost, verus_spec(verdict =>
    ensures
        (col_count != 1) ==> (verdict is RequiresSingleColumn),
        (col_count == 1 && (col_internal || partition_has_internal)) ==> (verdict is InternalColumn),
        (col_count == 1 && !col_internal && !partition_has_internal && (partition_has_dup || partition_contains_col))
            ==> (verdict is InvalidPartitionColumns),
        (col_count == 1 && !col_internal && !partition_has_internal && !partition_has_dup && !partition_contains_col)
            ==> (verdict is Valid),
))]
pub(crate) fn vector_index_columns_verdict(
    col_count: usize,
    col_internal: bool,
    partition_has_internal: bool,
    partition_has_dup: bool,
    partition_contains_col: bool,
) -> VectorIndexColsVerdict {
    if col_count != 1 {
        VectorIndexColsVerdict::RequiresSingleColumn
    } else if col_internal || partition_has_internal {
        VectorIndexColsVerdict::InternalColumn
    } else if partition_has_dup || partition_contains_col {
        VectorIndexColsVerdict::InvalidPartitionColumns
    } else {
        VectorIndexColsVerdict::Valid
    }
}

/// Whether a `CREATE VECTOR INDEX` dimensions option is strictly positive.
#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures
        valid <==> (dims > 0i64),
))]
pub(crate) fn vector_index_dimensions_valid(dims: i64) -> bool {
    dims > 0
}

/// Whether temporal clauses on `INSERT RECORDS` or `PATCH RECORDS` are admitted.
#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures
        valid <==> (
            system_is_default
            && !clamp
            && ((!patch && valid_is_default) || (patch && (valid_is_default || valid_is_from_to)))
        ),
))]
pub(crate) fn record_rows_temporal_valid(
    patch: bool,
    system_is_default: bool,
    clamp: bool,
    valid_is_default: bool,
    valid_is_from_to: bool,
) -> bool {
    if !system_is_default || clamp {
        return false;
    }
    if !patch {
        valid_is_default
    } else {
        valid_is_default || valid_is_from_to
    }
}

/// Whether `INSERT ... VALUES` has an explicit non-empty column list.
#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures
        valid <==> (expected > 0),
))]
pub(crate) fn insert_values_has_columns(expected: usize) -> bool {
    expected > 0
}

/// Whether an `INSERT` column list (when non-empty) matches the source query's schema width.
#[cfg_attr(verus_keep_ghost, verus_spec(matches =>
    ensures
        matches <==> (expected == 0 || expected == schema_len),
))]
pub(crate) fn insert_schema_width_matches(expected: usize, schema_len: usize) -> bool {
    expected == 0 || expected == schema_len
}

/// Converts a 1-based SQL ordinal position to a 0-based column index, returning `None` for `0`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(idx) ==> (number >= 1 && idx as int == number as int - 1),
        out is None ==> (number == 0),
))]
pub(crate) fn ordinal_one_based_to_zero_based(number: usize) -> Option<usize> {
    number.checked_sub(1)
}
