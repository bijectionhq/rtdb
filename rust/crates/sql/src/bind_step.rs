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
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CatalogScopeAction {
    ForwardToDefault,
    EmptyOutOfScope,
}

/// Validation verdict for one `CREATE TABLE` column declaration.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CreateColumnVerdict {
    Valid,
    NullableKey,
    NotNullUnsupported,
    DuplicateColumn,
    InternalColumn,
}

/// Validation verdict for `CREATE VECTOR INDEX` column and partition declarations.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SearchOption { History, Analyzer, Invalid }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is History <==> (key@ == "history"@ && !history),
    out is Analyzer <==> (key@ == "analyzer"@ && !analyzer),
    out is Invalid <==> ((key@ != "history"@ || history) && (key@ != "analyzer"@ || analyzer)),
))]
pub(crate) fn search_option(key: &str, history: bool, analyzer: bool) -> SearchOption {
    match key {
        "history" if !history => SearchOption::History,
        "analyzer" if !analyzer => SearchOption::Analyzer,
        _ => SearchOption::Invalid,
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum VectorOption { Dimensions, Method, Recall, Invalid }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Dimensions <==> (key@ == "dimensions"@ && !dimensions),
    out is Method <==> (key@ == "method"@ && !method),
    out is Recall <==> (key@ == "recall"@ && !recall),
    out is Invalid <==> ((key@ != "dimensions"@ || dimensions) && (key@ != "method"@ || method)
        && (key@ != "recall"@ || recall)),
))]
pub(crate) fn vector_option(key: &str, dimensions: bool, method: bool, recall: bool) -> VectorOption {
    match key {
        "dimensions" if !dimensions => VectorOption::Dimensions,
        "method" if !method => VectorOption::Method,
        "recall" if !recall => VectorOption::Recall,
        _ => VectorOption::Invalid,
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum IndexIssue { Options, Duplicate, Internal }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if partition || options { Some(IndexIssue::Options) }
        else if distinct != count { Some(IndexIssue::Duplicate) }
        else if internal { Some(IndexIssue::Internal) } else { None },
))]
pub(crate) fn index_issue(partition: bool, options: bool, count: usize, distinct: usize, internal: bool) -> Option<IndexIssue> {
    if partition || options { Some(IndexIssue::Options) }
    else if count != distinct { Some(IndexIssue::Duplicate) }
    else if internal { Some(IndexIssue::Internal) }
    else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == match analyzer { Some(value) => value, None => fallback },
    out.1 <==> history != Some(false),
))]
pub(crate) fn search_defaults<T>(analyzer: Option<T>, history: Option<bool>, fallback: T) -> (T, bool) {
    let selected = match analyzer { Some(value) => value, None => fallback };
    (selected, !matches!(history, Some(false)))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match verdict {
        CreateColumnVerdict::Valid => None,
        CreateColumnVerdict::NullableKey => Some("A PRIMARY KEY column cannot be nullable"),
        CreateColumnVerdict::NotNullUnsupported => Some("CREATE TABLE does not support NOT NULL column constraints"),
        CreateColumnVerdict::DuplicateColumn => Some("CREATE TABLE repeats a column"),
        CreateColumnVerdict::InternalColumn => Some("CREATE TABLE cannot declare internal columns"),
    },
))]
pub(crate) fn column_issue(verdict: CreateColumnVerdict) -> Option<&'static str> {
    use CreateColumnVerdict::*;
    match verdict {
        Valid => None,
        NullableKey => Some("A PRIMARY KEY column cannot be nullable"),
        NotNullUnsupported => Some("CREATE TABLE does not support NOT NULL column constraints"),
        DuplicateColumn => Some("CREATE TABLE repeats a column"),
        InternalColumn => Some("CREATE TABLE cannot declare internal columns"),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match key {
        PrimaryKey::NativeId => Ok(None),
        PrimaryKey::Derived(columns) => Ok(Some(columns)),
        PrimaryKey::InvalidColumns => Err("PRIMARY KEY requires distinct declared columns"),
        PrimaryKey::ConflictingId => Err("The declared PRIMARY KEY supplies _id"),
        PrimaryKey::UnkeyedPlacement => Err("The partition column must lead the PRIMARY KEY"),
    },
))]
pub(crate) fn derived_key<T>(key: PrimaryKey<T>) -> Result<Option<Vec<T>>, &'static str> {
    use PrimaryKey::*;
    match key {
        NativeId => Ok(None),
        Derived(columns) => Ok(Some(columns)),
        InvalidColumns => Err("PRIMARY KEY requires distinct declared columns"),
        ConflictingId => Err("The declared PRIMARY KEY supplies _id"),
        UnkeyedPlacement => Err("The partition column must lead the PRIMARY KEY"),
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum InsertNames { Implicit, Rename, Duplicate, Width }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Implicit <==> count == 0,
    out is Width <==> (count != 0 && count != width),
    out is Duplicate <==> (count != 0 && count == width && count != distinct),
    out is Rename <==> (count != 0 && count == width && count == distinct),
))]
pub(crate) fn insert_names(count: usize, width: usize, distinct: usize) -> InsertNames {
    if !insert_schema_width_matches(count, width) { InsertNames::Width }
    else if count == 0 { InsertNames::Implicit }
    else if distinct != count { InsertNames::Duplicate }
    else { InsertNames::Rename }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (finite && positive && at_most_one)))]
pub(crate) fn valid_recall(finite: bool, positive: bool, at_most_one: bool) -> bool {
    finite && positive && at_most_one
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (reserved && !(allow_id && id))))]
pub(crate) fn internal_column(reserved: bool, id: bool, allow_id: bool) -> bool {
    reserved && !(allow_id && id)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!system && !present)))]
pub(crate) fn missing_insert_field(system: bool, present: bool) -> bool {
    !system && !present
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (existing == 0)))]
pub(crate) fn inline_key_allowed(existing: usize) -> bool {
    existing == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!partitioned || leading)))]
pub(crate) fn placement_covered(partitioned: bool, leading: bool) -> bool {
    !partitioned || leading
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (sources == 0)))]
pub(crate) fn update_allowed(sources: usize) -> bool {
    sources == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (total != distinct)))]
pub(crate) fn repeated_columns(total: usize, distinct: usize) -> bool {
    total != distinct
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum PatchShape { MissingId, Reserved, Accepted }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is MissingId <==> !has_id,
    out is Reserved <==> (has_id && forbidden > 0),
    out is Accepted <==> (has_id && forbidden == 0),
))]
pub(crate) fn patch_shape(has_id: bool, forbidden: usize) -> PatchShape {
    if !has_id { PatchShape::MissingId }
    else if forbidden > 0 { PatchShape::Reserved }
    else { PatchShape::Accepted }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match bounds {
        None => (None, None),
        Some((first, second)) => (Some(first), second),
    },
))]
pub(crate) fn setting_bounds<T>(bounds: Option<(T, Option<T>)>) -> (Option<T>, Option<T>) {
    match bounds {
        Some((first, end)) => (Some(first), end),
        None => (None, None),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> returning == 0))]
pub(crate) fn erase_allowed(returning: usize) -> bool {
    returning == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> options == 0))]
pub(crate) fn explain_allowed(options: usize) -> bool {
    options == 0
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn index_admission_prioritizes_syntax_and_enforces_single_use() {
    assert_eq!(index_issue(true, false, 2, 1, true), Some(IndexIssue::Options));
    assert_eq!(index_issue(false, false, 2, 1, true), Some(IndexIssue::Duplicate));
    assert_eq!(index_issue(false, false, 2, 2, true), Some(IndexIssue::Internal));
    assert_eq!(search_defaults(None, None, 7), (7, true));
    assert_eq!(search_defaults(Some(2), Some(false), 7), (2, false));
    assert_eq!(search_option("history", true, false), SearchOption::Invalid);
    assert_eq!(search_option("analyzer", true, false), SearchOption::Analyzer);
    assert_eq!(vector_option("recall", false, false, true), VectorOption::Invalid);
    assert_eq!(vector_option("method", false, false, true), VectorOption::Method);
    assert!(!valid_recall(true, true, false));
    assert!(valid_recall(true, true, true));
    assert!(!internal_column(true, true, true));
    assert!(internal_column(true, true, false));
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn mutation_shapes_distinguish_implicit_names_and_duplicate_columns() {
    assert_eq!(insert_names(0, 3, 0), InsertNames::Implicit);
    assert_eq!(insert_names(2, 3, 1), InsertNames::Width);
    assert_eq!(insert_names(2, 2, 1), InsertNames::Duplicate);
    assert_eq!(insert_names(2, 2, 2), InsertNames::Rename);
    assert_eq!(patch_shape(false, 1), PatchShape::MissingId);
    assert_eq!(patch_shape(true, 1), PatchShape::Reserved);
    assert_eq!(derived_key(PrimaryKey::Derived(vec![2, 1])), Ok(Some(vec![2, 1])));
    assert!(column_issue(CreateColumnVerdict::NullableKey).is_some());
    assert_eq!(setting_bounds(Some((1, Some(2)))), (Some(1), Some(2)));
    assert!(!inline_key_allowed(1));
    assert!(placement_covered(false, false));
    assert!(!placement_covered(true, false));
    assert!(missing_insert_field(false, false));
    assert!(repeated_columns(2, 1));
    assert!(!erase_allowed(1));
    assert!(!explain_allowed(1));
    assert!(!update_allowed(1));
}
