//! Pure verified decision steps for declaration admission, label scoping, visibility checks,
//! and valid-time floor tightening carved from `tx/src/transact/candidate.rs`.
//!
//! `verification/verus/w8_tx_steps` mounts this file and `rust/crates/tx` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A declared key is immutable even when the replacement would omit every column.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum KeyDeclaration {
    Immutable,
    Implicit,
    CheckColumns,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Immutable <==> declared && !same,
        out is Implicit <==> (!declared || same) && empty,
        out is CheckColumns <==> (!declared || same) && !empty,
))]
pub(super) fn key_declaration(declared: bool, same: bool, empty: bool) -> KeyDeclaration {
    if declared && !same { KeyDeclaration::Immutable }
    else if empty { KeyDeclaration::Implicit }
    else { KeyDeclaration::CheckColumns }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn removing_a_declared_key_is_a_change_before_column_validation() {
    assert_eq!(key_declaration(true, false, true), KeyDeclaration::Immutable);
    assert_eq!(key_declaration(true, false, false), KeyDeclaration::Immutable);
    assert_eq!(key_declaration(true, true, true), KeyDeclaration::Implicit);
    assert_eq!(key_declaration(false, false, true), KeyDeclaration::Implicit);
    assert_eq!(key_declaration(true, true, false), KeyDeclaration::CheckColumns);
    assert_eq!(key_declaration(false, false, false), KeyDeclaration::CheckColumns);
}

/// How a put whose table and cells its caller hands over is staged.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum OwnedPut {
    /// The row expires inside its valid interval, so a deletion follows the put.
    Split,
    /// The put covers no instant.
    Empty,
    /// One put is staged. The arm's own versions name its place in the effect log where the arm reads them.
    Whole { own: Option<usize> },
}

/// `live` and `trailing` tell which parts of the valid interval the expiry leaves, and `next` is the place of the next effect.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Split <==> trailing,
        out is Empty <==> !trailing && !live,
        out matches OwnedPut::Whole { own } ==> own == (if tracked { Some(next) } else { None::<usize> }),
))]
pub(super) fn owned_put(live: bool, trailing: bool, tracked: bool, next: usize) -> OwnedPut {
    if trailing { OwnedPut::Split }
    else if !live { OwnedPut::Empty }
    else { OwnedPut::Whole { own: if tracked { Some(next) } else { None } } }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn an_owned_put_is_staged_whole_only_where_no_deletion_trails_it() {
    assert_eq!(owned_put(true, true, true, 3), OwnedPut::Split);
    assert_eq!(owned_put(false, true, false, 3), OwnedPut::Split);
    assert_eq!(owned_put(false, false, true, 3), OwnedPut::Empty);
    assert_eq!(owned_put(true, false, true, 3), OwnedPut::Whole { own: Some(3) });
    assert_eq!(owned_put(true, false, false, 3), OwnedPut::Whole { own: None });
}

/// Decision for fixing a table's placement class.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PlacementTransition {
    NoOp,
    Admit,
    RefuseImmutable,
}

/// Decision for declaring a visibility column on a non-builtin table.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VisibilityDeclareAction {
    NoOp,
    Admit,
    RefuseTtlConflict,
    RefuseImmutableOrNonEmpty,
}

/// Decision for enabling `SingleScopePerTx` on a table.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SingleScopeAction {
    Admit,
    RefuseNoVisibility,
    RefuseMixedScopes,
}

/// Validation gate for a put to a visibility-governed table.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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

/// Dropping an index succeeds iff at least one primary or side entry was removed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (removed_primary || removed_side),
))]
pub fn drop_index_removed(
    removed_primary: bool,
    removed_side: bool,
) -> bool {
    removed_primary || removed_side
}

/// Judges enabling `SingleScopePerTx` on a table.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is RefuseNoVisibility <==> !has_visibility,
        out is RefuseMixedScopes <==> (has_visibility && affected_labels_len > 1),
        out is Admit <==> (has_visibility && affected_labels_len <= 1),
))]
pub fn single_scope_action(has_visibility: bool, affected_labels_len: usize) -> SingleScopeAction {
    if !has_visibility {
        SingleScopeAction::RefuseNoVisibility
    } else if affected_labels_len > 1 {
        SingleScopeAction::RefuseMixedScopes
    } else {
        SingleScopeAction::Admit
    }
}

/// Whether `single_scope_per_tx` has been violated by affecting more than one distinct label.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (single_scope && affected_len > 1),
))]
pub fn single_scope_exceeded(single_scope: bool, affected_len: usize) -> bool {
    single_scope && affected_len > 1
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

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !advanced,
))]
pub(super) fn needs_meta_advance(advanced: bool) -> bool {
    !advanced
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!(!expires && !own && !labelled && !placed)),
))]
pub(super) fn retain_identity(expires: bool, own: bool, labelled: bool, placed: bool) -> bool {
    expires || own || labelled || placed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!dropped || changes),
))]
pub(super) fn adapter_target(dropped: bool, changes: bool) -> bool {
    changes || !dropped
}

/// Only an unguarded arm with no catalog changes needs to inspect its rows for observers.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires (!after_guard && catalog_empty) ==> call_requires(rows, ()),
    ensures
        (after_guard || !catalog_empty) ==> out,
        !after_guard && catalog_empty ==> call_ensures(rows, (), out),
))]
pub(super) fn track_arm<F: FnOnce() -> bool>(after_guard: bool, catalog_empty: bool, rows: F) -> bool {
    after_guard || !catalog_empty || rows()
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn arm_tracking_consults_rows_only_without_after_guard_or_catalog_changes() {
    for (guard, empty) in [(true, true), (true, false), (false, false), (false, true)] {
        for observed in [false, true] {
            let mut scanned = false;
            let tracked = track_arm(guard, empty, || {
                scanned = true;
                observed
            });
            assert_eq!(scanned, !guard && empty);
            assert_eq!(tracked, !scanned || observed);
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (visibility || prior || observed),
))]
pub(super) fn track_versions(visibility: bool, prior: bool, observed: bool) -> bool {
    visibility || prior || observed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (labelled ==> literal),
))]
pub(super) fn delete_time(labelled: bool, literal: bool) -> bool {
    !labelled || literal
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (family || pending),
))]
pub(super) fn already_closed(family: bool, pending: bool) -> bool {
    family || pending
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (time && span && position),
))]
pub(super) fn source_coords(time: bool, span: bool, position: bool) -> bool {
    time && span && position
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (at == time && version == target && ordinal == index),
))]
pub(super) fn marked_version(at: i64, version: u64, ordinal: u64, time: i64, target: u64, index: u64) -> bool {
    at == time && version == target && ordinal == index
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (constrained && (declared || touched)),
))]
pub(super) fn check_ranges(constrained: bool, declared: bool, touched: bool) -> bool {
    constrained && (declared || touched)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!reserved && ordered),
))]
pub(super) fn ordered_column(reserved: bool, ordered: bool) -> bool {
    ordered && !reserved
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (start < end && live),
))]
pub(super) fn visible_slice(start: i64, end: i64, live: bool) -> bool {
    live && start < end
}

#[cfg(test)]
mod candidate_decisions {
    use super::*;

    #[test]
    fn only_unobserved_plain_puts_can_give_up_the_identity() {
        assert!(!retain_identity(false, false, false, false));
        assert!(retain_identity(true, false, false, false));
        assert!(retain_identity(false, false, true, false));
        assert!(retain_identity(false, false, false, true));
        assert!(track_versions(false, true, false));
        assert!(already_closed(false, true));
    }

    #[test]
    fn kept_versions_need_the_exact_mark_and_a_live_span() {
        assert!(marked_version(-1, 2, 3, -1, 2, 3));
        assert!(!marked_version(-1, 2, 3, -1, 2, 4));
        assert!(!source_coords(true, true, false));
        assert!(!visible_slice(1, 1, true));
        assert!(!visible_slice(1, 2, false));
    }

    #[test]
    fn candidate_admission_preserves_table_and_time_rules() {
        assert!(adapter_target(true, true));
        assert!(!adapter_target(true, false));
        assert!(delete_time(true, true));
        assert!(!delete_time(true, false));
        assert!(check_ranges(true, true, false));
        assert!(!ordered_column(true, true));
    }
}
