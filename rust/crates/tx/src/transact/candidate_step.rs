//! Pure verified decision steps for declaration admission, label scoping, visibility checks,
//! and valid-time floor tightening carved from `tx/src/transact/candidate.rs`.
//!
//! `verification/verus/w8_tx_steps` mounts this file and `rust/crates/tx` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Decision for fixing a table's placement class.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PlacementTransition {
    NoOp,
    Admit,
    RefuseImmutable,
}

/// Decision for declaring or staging a side index.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SideIndexAction {
    IdempotentNoOp,
    RefuseActiveConflict,
    RefuseInvalidPrepare,
    RefuseOtherOwnerStage,
    Stage,
    RefuseStagedMismatch,
    Activate,
}

/// Decision for declaring a visibility column on a non-builtin table.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum VisibilityDeclareAction {
    NoOp,
    Admit,
    RefuseTtlConflict,
    RefuseImmutableOrNonEmpty,
}

/// Decision for enabling `SingleLabelPerTx` on a table.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SingleLabelAction {
    Admit,
    RefuseNoVisibility,
    RefuseMixedLabels,
}

/// Validation gate for a put to a visibility-governed table.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum LabelledPutGate {
    Admit,
    InvalidLabel,
    InvalidTimeOrCells,
}

/// Judges a table placement class transition before checking existing table state.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is NoOp <==> same_class,
        out is RefuseImmutable <==> (!same_class && (!held_is_home || new_is_home)),
        out is Admit <==> (!same_class && held_is_home && !new_is_home),
))]
pub fn placement_transition(
    same_class: bool,
    held_is_home: bool,
    new_is_home: bool,
) -> PlacementTransition {
    if same_class {
        PlacementTransition::NoOp
    } else if !held_is_home || new_is_home {
        PlacementTransition::RefuseImmutable
    } else {
        PlacementTransition::Admit
    }
}

/// A dropped table may only be redeclared via `Declaration::Schema`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (!dropped || is_schema),
))]
pub fn dropped_redeclare_allowed(dropped: bool, is_schema: bool) -> bool {
    !dropped || is_schema
}

/// Checks that a primary index has a nonempty name and pairwise distinct columns.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (!name_empty && unique_columns >= 1 && unique_columns - 1 == additional_columns),
))]
pub fn index_columns_valid(
    name_empty: bool,
    unique_columns: usize,
    additional_columns: usize,
) -> bool {
    !name_empty && unique_columns >= 1 && unique_columns - 1 == additional_columns
}

/// A side index requires between 1 and 16 distinct stored columns.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (1 <= raw_len && raw_len <= 16 && unique_len == raw_len),
))]
pub fn side_index_columns_valid(raw_len: usize, unique_len: usize) -> bool {
    raw_len >= 1 && raw_len <= 16 && unique_len == raw_len
}

/// Decides the side-index declaration action from existing active and staged state.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is RefuseActiveConflict <==> (has_prior && (is_prepare || !prior_same)),
        out is IdempotentNoOp <==> (has_prior && !is_prepare && prior_same),
        out is RefuseInvalidPrepare <==> (!has_prior && is_prepare && (!lease_valid || !kind_maintained)),
        out is RefuseOtherOwnerStage <==> (
            !has_prior && is_prepare && lease_valid && kind_maintained && has_live_stage && !stage_owner_matches
        ),
        out is Stage <==> (
            !has_prior && is_prepare && lease_valid && kind_maintained && (!has_live_stage || stage_owner_matches)
        ),
        out is RefuseStagedMismatch <==> (!has_prior && !is_prepare && has_live_stage && !stage_def_same),
        out is Activate <==> (!has_prior && !is_prepare && (!has_live_stage || stage_def_same)),
))]
pub fn side_index_action(
    has_prior: bool,
    prior_same: bool,
    is_prepare: bool,
    lease_valid: bool,
    kind_maintained: bool,
    has_live_stage: bool,
    stage_owner_matches: bool,
    stage_def_same: bool,
) -> SideIndexAction {
    if has_prior {
        if is_prepare || !prior_same {
            SideIndexAction::RefuseActiveConflict
        } else {
            SideIndexAction::IdempotentNoOp
        }
    } else if is_prepare {
        if !lease_valid || !kind_maintained {
            SideIndexAction::RefuseInvalidPrepare
        } else if has_live_stage && !stage_owner_matches {
            SideIndexAction::RefuseOtherOwnerStage
        } else {
            SideIndexAction::Stage
        }
    } else if has_live_stage && !stage_def_same {
        SideIndexAction::RefuseStagedMismatch
    } else {
        SideIndexAction::Activate
    }
}

/// A table cannot carry both a visibility column and a TTL.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == !(has_visibility && has_ttl),
))]
pub fn ttl_allowed(has_visibility: bool, has_ttl: bool) -> bool {
    !(has_visibility && has_ttl)
}

/// A range constraint must name an existing index on the same table.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (same_table && index_exists),
))]
pub fn range_constraint_target_valid(same_table: bool, index_exists: bool) -> bool {
    same_table && index_exists
}

/// A grouped constraint requires a nonempty name and a nonzero prefix width when specified.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (!name_empty && !prefix_is_zero),
))]
pub fn grouped_constraint_valid(name_empty: bool, prefix_is_zero: bool) -> bool {
    !name_empty && !prefix_is_zero
}

/// Judges a visibility column declaration on a non-builtin table.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is RefuseTtlConflict <==> has_ttl,
        out is NoOp <==> (!has_ttl && same_visibility),
        out is RefuseImmutableOrNonEmpty <==> (!has_ttl && !same_visibility && (has_existing_visibility || holds_rows)),
        out is Admit <==> (!has_ttl && !same_visibility && !has_existing_visibility && !holds_rows),
))]
pub fn visibility_declare_action(
    has_ttl: bool,
    same_visibility: bool,
    has_existing_visibility: bool,
    holds_rows: bool,
) -> VisibilityDeclareAction {
    if has_ttl {
        VisibilityDeclareAction::RefuseTtlConflict
    } else if same_visibility {
        VisibilityDeclareAction::NoOp
    } else if has_existing_visibility || holds_rows {
        VisibilityDeclareAction::RefuseImmutableOrNonEmpty
    } else {
        VisibilityDeclareAction::Admit
    }
}

/// Dropping an index succeeds iff at least one primary, side, or staged entry was removed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (removed_primary || removed_side || removed_staged),
))]
pub fn drop_index_removed(
    removed_primary: bool,
    removed_side: bool,
    removed_staged: bool,
) -> bool {
    removed_primary || removed_side || removed_staged
}

/// Judges enabling `SingleLabelPerTx` on a table.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is RefuseNoVisibility <==> !has_visibility,
        out is RefuseMixedLabels <==> (has_visibility && affected_labels_len > 1),
        out is Admit <==> (has_visibility && affected_labels_len <= 1),
))]
pub fn single_label_action(has_visibility: bool, affected_labels_len: usize) -> SingleLabelAction {
    if !has_visibility {
        SingleLabelAction::RefuseNoVisibility
    } else if affected_labels_len > 1 {
        SingleLabelAction::RefuseMixedLabels
    } else {
        SingleLabelAction::Admit
    }
}

/// Whether `single_label_per_tx` has been violated by affecting more than one distinct label.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (single_label && affected_len > 1),
))]
pub fn single_label_exceeded(single_label: bool, affected_len: usize) -> bool {
    single_label && affected_len > 1
}

/// Whether a writer (unrestricted or scoped) is admitted to modify the given label set.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (unrestricted || (!labels_empty && all_may_change)),
))]
pub fn scoped_labels_admitted(
    unrestricted: bool,
    labels_empty: bool,
    all_may_change: bool,
) -> bool {
    unrestricted || (!labels_empty && all_may_change)
}

/// A scoped writer may only write or erase tables that declare a visibility column.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (!is_scoped || has_visibility),
))]
pub fn scoped_table_definition_admitted(is_scoped: bool, has_visibility: bool) -> bool {
    !is_scoped || has_visibility
}

/// Whether a local candidate version covers `at` in the table's current generation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (valid_contains && (!is_put || position >= generation)),
))]
pub fn local_version_visible(
    valid_contains: bool,
    is_put: bool,
    position: u64,
    generation: u64,
) -> bool {
    valid_contains && (!is_put || position >= generation)
}

/// Validates a put's label cell, literal valid time, and literal cells under visibility governance.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is InvalidLabel <==> (has_visibility && !has_label_value),
        out is InvalidTimeOrCells <==> (has_visibility && has_label_value && (!valid_is_literal || !all_literal_cells)),
        out is Admit <==> (!has_visibility || (has_label_value && valid_is_literal && all_literal_cells)),
))]
pub fn labelled_put_valid(
    has_visibility: bool,
    has_label_value: bool,
    valid_is_literal: bool,
    all_literal_cells: bool,
) -> LabelledPutGate {
    if has_visibility && !has_label_value {
        LabelledPutGate::InvalidLabel
    } else if has_visibility && (!valid_is_literal || !all_literal_cells) {
        LabelledPutGate::InvalidTimeOrCells
    } else {
        LabelledPutGate::Admit
    }
}

/// A table reference must name both a nonempty schema and a nonempty table name.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (!schema_empty && !table_empty),
))]
pub fn table_name_parts_valid(schema_empty: bool, table_empty: bool) -> bool {
    !schema_empty && !table_empty
}

/// A document column must be nonempty and not a reserved system column name.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (!name_empty && !is_reserved),
))]
pub fn column_name_valid(name_empty: bool, is_reserved: bool) -> bool {
    !name_empty && !is_reserved
}

/// A byte-keyed index cell must be null/undefined or carry a valid index key encoding.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (is_null_or_undef || has_index_key),
))]
pub fn index_key_value_valid(is_null_or_undef: bool, has_index_key: bool) -> bool {
    is_null_or_undef || has_index_key
}

/// A declared visibility column must be binary (or undeclared when the table has no declared schema yet).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == ((column_present && is_binary_type) || (!column_present && !schema_declared)),
))]
pub fn label_column_type_valid(
    column_present: bool,
    is_binary_type: bool,
    schema_declared: bool,
) -> bool {
    (column_present && is_binary_type) || (!column_present && !schema_declared)
}

/// Monotonically tightens a valid-time read floor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= current && out <= candidate,
        out == current || out == candidate,
))]
pub fn tighten_valid_floor(current: i64, candidate: i64) -> i64 {
    if candidate < current { candidate } else { current }
}
