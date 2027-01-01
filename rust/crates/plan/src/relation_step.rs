//! Pure relation-schema, apply-kind, window-offset, confinement, and relation-validation
//! state machines carved from `plan::relation`.
//!
//! `verification/verus/w10_plsx_steps` mounts this file and `rust/crates/plan` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Tag identifying an `ApplyKind` for pure schema validation.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ApplyKindTag {
    Inner,
    Left,
    LeftUnnest,
    Single,
    Semi,
    Anti,
    Mark,
    Scalar,
    Exists,
    Pull,
    PullMany,
}

/// Schema construction mode selected by `ApplyKind::result_schema`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ApplySchemaMode {
    RelationalConcat,
    RelationalNullableRight,
    RelationalInputOnly,
    ScalarMark,
    ScalarSingle,
    ScalarExists,
    ScalarPull,
    ScalarPullMany,
    UnexpectedOutput,
    MissingOutput,
}

/// Classifies the schema construction rule for an `ApplyKind` and whether a scalar output field was declared.
#[cfg_attr(verus_keep_ghost, verus_spec(mode =>
    ensures
        ((kind is Inner || kind is Left || kind is LeftUnnest || kind is Single || kind is Semi || kind is Anti) && has_output)
            ==> (mode is UnexpectedOutput),
        (kind is Inner && !has_output) ==> (mode is RelationalConcat),
        ((kind is Left || kind is LeftUnnest || kind is Single) && !has_output) ==> (mode is RelationalNullableRight),
        ((kind is Semi || kind is Anti) && !has_output) ==> (mode is RelationalInputOnly),
        ((kind is Mark || kind is Scalar || kind is Exists || kind is Pull || kind is PullMany) && !has_output)
            ==> (mode is MissingOutput),
        (kind is Mark && has_output) ==> (mode is ScalarMark),
        (kind is Scalar && has_output) ==> (mode is ScalarSingle),
        (kind is Exists && has_output) ==> (mode is ScalarExists),
        (kind is Pull && has_output) ==> (mode is ScalarPull),
        (kind is PullMany && has_output) ==> (mode is ScalarPullMany),
))]
pub(crate) fn classify_apply_schema(kind: ApplyKindTag, has_output: bool) -> ApplySchemaMode {
    match kind {
        ApplyKindTag::Inner => {
            if has_output { ApplySchemaMode::UnexpectedOutput } else { ApplySchemaMode::RelationalConcat }
        }
        ApplyKindTag::Left | ApplyKindTag::LeftUnnest | ApplyKindTag::Single => {
            if has_output { ApplySchemaMode::UnexpectedOutput } else { ApplySchemaMode::RelationalNullableRight }
        }
        ApplyKindTag::Semi | ApplyKindTag::Anti => {
            if has_output { ApplySchemaMode::UnexpectedOutput } else { ApplySchemaMode::RelationalInputOnly }
        }
        ApplyKindTag::Mark => {
            if has_output { ApplySchemaMode::ScalarMark } else { ApplySchemaMode::MissingOutput }
        }
        ApplyKindTag::Scalar => {
            if has_output { ApplySchemaMode::ScalarSingle } else { ApplySchemaMode::MissingOutput }
        }
        ApplyKindTag::Exists => {
            if has_output { ApplySchemaMode::ScalarExists } else { ApplySchemaMode::MissingOutput }
        }
        ApplyKindTag::Pull => {
            if has_output { ApplySchemaMode::ScalarPull } else { ApplySchemaMode::MissingOutput }
        }
        ApplyKindTag::PullMany => {
            if has_output { ApplySchemaMode::ScalarPullMany } else { ApplySchemaMode::MissingOutput }
        }
    }
}

/// Whether `Mark` or `Scalar` apply receives the required single dependent column.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (dep_col_count == 1),
))]
pub(crate) fn apply_single_dependent_column_valid(dep_col_count: usize) -> bool {
    dep_col_count == 1
}

/// Whether a `LEAD`/`LAG` window offset fits within signed 64-bit bounds.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (offset <= i64::MAX as u64),
))]
pub(crate) fn window_offset_valid(offset: u64) -> bool {
    offset <= i64::MAX as u64
}

/// Whether a relation node supports disjoint physical IID scan confinement.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (!has_row_numbers && (is_stored_scan || (is_passthrough_unary && child_allowed))),
))]
pub(crate) fn iid_scan_confinement_allowed(
    has_row_numbers: bool,
    is_stored_scan: bool,
    is_passthrough_unary: bool,
    child_allowed: bool,
) -> bool {
    !has_row_numbers && (is_stored_scan || (is_passthrough_unary && child_allowed))
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: plan_parameters = RTDB.Query.Parameters.slotCount
pub(crate) open spec fn relation_parameter_count_spec(highest: Option<usize>) -> nat {
    match highest {
        None => 0nat,
        Some(i) => if i < usize::MAX { (i as nat) + 1 } else { usize::MAX as nat },
    }
}

}

/// Computes `Relation::parameter_count` from the highest zero-based parameter index, if any.
#[cfg_attr(verus_keep_ghost, verus_spec(count =>
    ensures
        count == relation_parameter_count_spec(max_index),
        (max_index is None) ==> (count == 0usize),
        max_index matches Some(i) ==> (i < usize::MAX ==> (count == i + 1)),
        max_index matches Some(i) ==> (i == usize::MAX ==> (count == usize::MAX)),
))]
pub(crate) fn relation_parameter_count(max_index: Option<usize>) -> usize {
    match max_index {
        Some(index) => index.saturating_add(1),
        None => 0,
    }
}

/// Whether a `LIMIT` or `OFFSET` expression is a parameter or a non-negative signed integer literal.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (is_param || (is_signed_int_literal && int_val >= 0)),
))]
pub(crate) fn row_count_bound_valid(
    is_param: bool,
    is_signed_int_literal: bool,
    int_val: i64,
) -> bool {
    is_param || (is_signed_int_literal && int_val >= 0)
}

/// Whether a join's condition presence is legal (`Cross` join forbids a condition).
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == !(is_cross && has_condition),
))]
pub(crate) fn cross_join_condition_valid(is_cross: bool, has_condition: bool) -> bool {
    !(is_cross && has_condition)
}

/// Whether a join requires an explicit disjoint-column check beyond `result_schema` (`Semi`/`Anti`).
#[cfg_attr(verus_keep_ghost, verus_spec(needed =>
    ensures
        needed == is_semi_or_anti,
))]
pub(crate) fn join_requires_disjoint_columns(is_semi_or_anti: bool) -> bool {
    is_semi_or_anti
}

/// Whether a scan's temporal bounds and predicates are all non-volatile.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (!valid_drawn && !system_drawn && !any_pred_volatile),
))]
pub(crate) fn scan_volatility_valid(
    valid_drawn: bool,
    system_drawn: bool,
    any_pred_volatile: bool,
) -> bool {
    !valid_drawn && !system_drawn && !any_pred_volatile
}

/// Whether an aggregate's argument presence matches `CountStar` (only `CountStar` omits its argument).
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (is_count_star == !has_argument),
))]
pub(crate) fn count_star_argument_valid(is_count_star: bool, has_argument: bool) -> bool {
    is_count_star == !has_argument
}

/// Whether `DISTINCT` is permitted on the given aggregate function.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (!distinct || supports_distinct),
))]
pub(crate) fn aggregate_distinct_allowed(distinct: bool, supports_distinct: bool) -> bool {
    !distinct || supports_distinct
}

/// Whether a percentile aggregate's `DISTINCT` and `ORDER BY` modifiers are both absent.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (!is_percentile || (!distinct && order_by_empty)),
))]
pub(crate) fn percentile_modifiers_valid(
    is_percentile: bool,
    distinct: bool,
    order_by_empty: bool,
) -> bool {
    !is_percentile || (!distinct && order_by_empty)
}

/// Row counts, serialization and validation visit the same half-open range of literal pages.
#[cfg_attr(verus_keep_ghost, verus_spec(pages =>
    ensures
        pages.start == 0,
        pages.end == page_count,
))]
pub(crate) fn literal_page_indices(page_count: usize) -> core::ops::Range<usize> {
    0..page_count
}

/// A literal row or Arrow page must supply exactly one column per schema field.
#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures
        valid == (columns == schema_width),
))]
pub(crate) fn literal_width_valid(columns: usize, schema_width: usize) -> bool {
    columns == schema_width
}

/// Whether a set operator's output width matches both its left and right input schemas.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (out_len == left_len && out_len == right_len),
))]
pub(crate) fn set_widths_match(out_len: usize, left_len: usize, right_len: usize) -> bool {
    out_len == left_len && out_len == right_len
}

/// Whether the four `PatchGaps` column identifiers are pairwise distinct.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (iid != valid_from && iid != valid_to && iid != document
            && valid_from != valid_to && valid_from != document && valid_to != document),
))]
pub(crate) fn patch_gap_columns_distinct(
    iid: u32,
    valid_from: u32,
    valid_to: u32,
    document: u32,
) -> bool {
    iid != valid_from
        && iid != valid_to
        && iid != document
        && valid_from != valid_to
        && valid_from != document
        && valid_to != document
}

/// Whether a `Window` relation node declares at least one window expression.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (count > 0),
))]
pub(crate) fn window_expressions_nonempty(count: usize) -> bool {
    count > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == argument,
    out.1 == filter,
))]
pub(crate) fn aggregate_operands<T>(argument: Option<T>, filter: Option<T>) -> (Option<T>, Option<T>) {
    (argument, filter)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == offset,
    out.1 == fetch,
))]
pub(crate) fn row_bounds<T>(offset: Option<T>, fetch: Option<T>) -> (Option<T>, Option<T>) {
    (offset, fetch)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires prior is None ==> call_requires(check, ()),
    ensures
        prior is Some ==> out == prior,
        prior is None ==> call_ensures(check, (), out),
))]
pub(crate) fn first_column_error<E, F: FnOnce() -> Option<E>>(prior: Option<E>, check: F) -> Option<E> {
    match prior {
        Some(error) => Some(error),
        None => check(),
    }
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ModifierError { Distinct, Order, Percentile }

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ScalarShape { Column(bool), Exists, Document(bool) }

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(crate) enum ApplyLayout<T> { Concat, Nullable, Input, Append(T, ScalarShape) }

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(crate) enum OutputError { Missing, Unexpected }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (!mark || boolean),
))]
pub(crate) fn mark_column_valid(mark: bool, boolean: bool) -> bool {
    !mark || boolean
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if distinct && !supported { Some(ModifierError::Distinct) }
        else if !order_allowed { Some(ModifierError::Order) }
        else if percentile && (distinct || !empty) { Some(ModifierError::Percentile) }
        else { None },
))]
pub(crate) fn modifier_error(distinct: bool, supported: bool, order_allowed: bool, percentile: bool, empty: bool) -> Option<ModifierError> {
    if !aggregate_distinct_allowed(distinct, supported) {
        Some(ModifierError::Distinct)
    } else if !order_allowed {
        Some(ModifierError::Order)
    } else if !percentile_modifiers_valid(percentile, distinct, empty) {
        Some(ModifierError::Percentile)
    } else {
        None
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (column == document),
))]
pub(crate) fn patch_nullable(column: u32, document: u32) -> bool {
    column == document
}
