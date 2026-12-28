//! Pure verified decision steps and state machines for `rtdb-session::statement_read`.
//!
//! Covers delivery guard admission, COPY query validation, autocommit-idle detection, returning-statement error
//! routing, exact-cut database matching, plain Arrow column admission, column presence
//! checks, collection admission gating, per-column Arrow bindability, tracked byte
//! argument checks, scalar-run and byte-run eligibility, plain float-list validation,
//! collection leaf checks, and tracked-scalar classification.
//!
//! `verification/verus/w12_csde_steps` mounts this file and `rust/crates/session` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: session_admission = RTDB.Query.ExplicitSession.checksOwnDelivery
pub(super) open spec fn checks_own_delivery(unguarded: bool) -> bool {
    !unguarded
}
}

/// Only a statement with its own guard can proceed to the asynchronous delivery check.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> checks_own_delivery(absence is Some),
    out matches Err(reason) ==> absence == Some(reason),
))]
pub(super) fn require_guard<R>(absence: Option<R>) -> Result<(), R> {
    match absence {
        None => Ok(()),
        Some(reason) => Err(reason),
    }
}

/// Validation verdict for `StatementBinding::prepare_copy_query`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum CopyQueryVerdict {
    Admitted,
    DmlNotAllowed,
    TooManyParameterTypes,
}

/// Error recovery action after a failed `execute_bound_returning`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ReturningErrorAction {
    Abandon,
    FailTransaction,
}

/// Routing decision for `capture_statement_read_at`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ExactCutRoute {
    DefaultRead,
    ForeignDatabase,
    PinnedExact,
}

/// Coarse Arrow field category inspected by `can_bind_arrow`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ArrowFieldKind {
    UnsupportedUnionOrRun,
    List,
    FixedSizeList,
    Struct,
    Scalar,
}

/// Extension/type category inspected by `tracked_scalar`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum TrackedScalarKind {
    KnownExtension,
    NullNoExt,
    PlainNoExt,
    Unsupported,
}

/// Validates a prepared COPY TO query against DML prohibition and parameter hint count.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        is_dml ==> (out is DmlNotAllowed),
        (!is_dml && hint_count > param_count) ==> (out is TooManyParameterTypes),
        (!is_dml && hint_count <= param_count) ==> (out is Admitted),
))]
pub fn copy_query_admitted(
    is_dml: bool,
    hint_count: usize,
    param_count: usize,
) -> CopyQueryVerdict {
    if is_dml {
        CopyQueryVerdict::DmlNotAllowed
    } else if hint_count > param_count {
        CopyQueryVerdict::TooManyParameterTypes
    } else {
        CopyQueryVerdict::Admitted
    }
}

/// Whether `execute_bound_returning` runs as an implicit autocommit transaction.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (auto_commit && is_idle),
))]
pub fn autocommit_idle(auto_commit: bool, is_idle: bool) -> bool {
    auto_commit && is_idle
}

/// Chooses whether an error in `execute_bound_returning` abandons or fails the transaction.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        autocommit ==> (out is Abandon),
        !autocommit ==> (out is FailTransaction),
))]
pub fn returning_error_action(autocommit: bool) -> ReturningErrorAction {
    if autocommit {
        ReturningErrorAction::Abandon
    } else {
        ReturningErrorAction::FailTransaction
    }
}

/// Routes `capture_statement_read_at` based on exact-cut presence and database match.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !has_cut ==> (out is DefaultRead),
        (has_cut && !same_database) ==> (out is ForeignDatabase),
        (has_cut && same_database) ==> (out is PinnedExact),
))]
pub fn exact_cut_route(has_cut: bool, same_database: bool) -> ExactCutRoute {
    if !has_cut {
        ExactCutRoute::DefaultRead
    } else if !same_database {
        ExactCutRoute::ForeignDatabase
    } else {
        ExactCutRoute::PinnedExact
    }
}

/// Whether an Arrow parameter batch contains at least one column.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> num_columns != 0usize,
))]
pub fn arrow_batch_has_columns(num_columns: usize) -> bool {
    num_columns != 0
}

/// Whether a single Arrow column qualifies for direct binding without row admission.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (metadata_empty && is_plain_primitive && valid_row0),
))]
pub fn binds_arrow_field_plain(
    metadata_empty: bool,
    is_plain_primitive: bool,
    valid_row0: bool,
) -> bool {
    metadata_empty && is_plain_primitive && valid_row0
}

/// Whether `try_open_arrow` permits collection columns on the direct Arrow path.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (track || notices_empty || !observes_execution),
))]
pub fn arrow_collections_admitted(
    track: bool,
    notices_empty: bool,
    observes_execution: bool,
) -> bool {
    track || notices_empty || !observes_execution
}

/// The only additional observation that can change the binding decision.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ColumnCheck {
    None,
    Collection,
    Tracked,
    Logical,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Tracked) <==> (kind is Scalar && track),
        (out is Logical) <==> (kind is Scalar && !track),
        (out is Collection) <==> (admit_collections && (
            kind is Struct
            || (kind is List && !plain_float)
            || (kind is FixedSizeList && !(plain_float && width_positive))
        )),
))]
pub fn column_check(
    kind: ArrowFieldKind,
    track: bool,
    admit_collections: bool,
    plain_float: bool,
    width_positive: bool,
) -> ColumnCheck {
    let needs_collection = match kind {
        ArrowFieldKind::Scalar => return if track { ColumnCheck::Tracked } else { ColumnCheck::Logical },
        ArrowFieldKind::List => !plain_float,
        ArrowFieldKind::FixedSizeList => !(plain_float && width_positive),
        ArrowFieldKind::Struct => true,
        ArrowFieldKind::UnsupportedUnionOrRun => return ColumnCheck::None,
    };
    if admit_collections && needs_collection { ColumnCheck::Collection } else { ColumnCheck::None }
}

#[cfg(test)]
#[test]
fn arrow_checks_only_the_fact_that_can_change_binding() {
    use ArrowFieldKind::{FixedSizeList, List, Scalar, Struct, UnsupportedUnionOrRun};
    assert_eq!(column_check(FixedSizeList, false, true, true, false), ColumnCheck::Collection);
    assert_eq!(column_check(FixedSizeList, false, true, true, true), ColumnCheck::None);
    assert_eq!(column_check(List, true, true, true, false), ColumnCheck::None);
    assert_eq!(column_check(Struct, true, false, false, false), ColumnCheck::None);
    assert_eq!(column_check(UnsupportedUnionOrRun, true, true, false, false), ColumnCheck::None);
    assert_eq!(column_check(Scalar, true, false, false, false), ColumnCheck::Tracked);
    assert_eq!(column_check(Scalar, false, true, false, false), ColumnCheck::Logical);
}

/// Decides whether one Arrow parameter column is directly bindable under `can_bind_arrow`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (kind is UnsupportedUnionOrRun) ==> !out,
        (kind is List) ==> (out <==> (is_plain_float_list || (admit_collections && collection_ok))),
        (kind is FixedSizeList) ==> (out <==> ((is_plain_float_list && width_positive) || (admit_collections && collection_ok))),
        (kind is Struct) ==> (out <==> (admit_collections && collection_ok)),
        (kind is Scalar && track) ==> (out <==> tracked_ok),
        (kind is Scalar && !track) ==> (out <==> scalar_logical_ok),
))]
pub fn arrow_column_bindable(
    kind: ArrowFieldKind,
    track: bool,
    admit_collections: bool,
    is_plain_float_list: bool,
    width_positive: bool,
    collection_ok: bool,
    tracked_ok: bool,
    scalar_logical_ok: bool,
) -> bool {
    match kind {
        ArrowFieldKind::UnsupportedUnionOrRun => false,
        ArrowFieldKind::List => is_plain_float_list || (admit_collections && collection_ok),
        ArrowFieldKind::FixedSizeList => {
            (is_plain_float_list && width_positive) || (admit_collections && collection_ok)
        }
        ArrowFieldKind::Struct => admit_collections && collection_ok,
        ArrowFieldKind::Scalar => {
            if track {
                tracked_ok
            } else {
                scalar_logical_ok
            }
        }
    }
}

/// Whether a tracked byte-argument column is plain Utf8/Binary without extension metadata and non-null at row 0.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_utf8_or_binary && !has_extension_key && valid_row0),
))]
pub fn tracked_byte_arg_ok(
    is_utf8_or_binary: bool,
    has_extension_key: bool,
    valid_row0: bool,
) -> bool {
    is_utf8_or_binary && !has_extension_key && valid_row0
}

/// Whether `can_bind_plain_scalar_runs` admits the batch (all columns compatible, at least one run and one plain column).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (all_compatible && has_run && has_plain),
))]
pub fn plain_scalar_runs_ok(all_compatible: bool, has_run: bool, has_plain: bool) -> bool {
    all_compatible && has_run && has_plain
}

/// Whether a single column qualifies under `can_bind_only_byte_runs`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (is_run_end_encoded && field_meta_empty && child_meta_empty && child_is_bytes && row0_non_null),
))]
pub fn byte_run_column_ok(
    is_run_end_encoded: bool,
    field_meta_empty: bool,
    child_meta_empty: bool,
    child_is_bytes: bool,
    row0_non_null: bool,
) -> bool {
    is_run_end_encoded && field_meta_empty && child_meta_empty && child_is_bytes && row0_non_null
}

/// Whether a list field qualifies as a plain `$data$` float list without metadata.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (field_meta_empty && child_meta_empty && child_is_data_name && child_is_float),
))]
pub fn plain_float_list_ok(
    field_meta_empty: bool,
    child_meta_empty: bool,
    child_is_data_name: bool,
    child_is_float: bool,
) -> bool {
    field_meta_empty && child_meta_empty && child_is_data_name && child_is_float
}

/// Whether a leaf field inside `compatible_collection` is a plain signed/tracked scalar.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (metadata_empty && !is_unsigned && tracked_ok),
))]
pub fn plain_collection_leaf_ok(
    metadata_empty: bool,
    is_unsigned: bool,
    tracked_ok: bool,
) -> bool {
    metadata_empty && !is_unsigned && tracked_ok
}

/// Whether a field qualifies under `tracked_scalar`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (kind is KnownExtension) ==> out,
        (kind is NullNoExt) ==> (out <==> (is_nullable && metadata_empty)),
        (kind is PlainNoExt) ==> (out <==> (metadata_empty && is_standard_scalar)),
        (kind is Unsupported) ==> !out,
))]
pub fn tracked_scalar_ok(
    kind: TrackedScalarKind,
    metadata_empty: bool,
    is_nullable: bool,
    is_standard_scalar: bool,
) -> bool {
    match kind {
        TrackedScalarKind::KnownExtension => true,
        TrackedScalarKind::NullNoExt => is_nullable && metadata_empty,
        TrackedScalarKind::PlainNoExt => metadata_empty && is_standard_scalar,
        TrackedScalarKind::Unsupported => false,
    }
}
