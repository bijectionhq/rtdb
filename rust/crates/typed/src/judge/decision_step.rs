//! Pure, self-contained Verus-verified decision steps for `typed/src/judge.rs`.
//!
//! Kept free of `sha2`, `uuid`, and crate-internal imports so both Cargo Verus and
//! `verification/verus/typed_fold_core_steps` mount this file directly.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Admission gate for a submission carrying a procedure invocation.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ProcedureGate {
    Admit,
    EvidenceUnavailable,
    InvalidMutation,
}

/// Column type admission verdict for `int64_column`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ColumnTypeVerdict {
    Ok,
    CounterType,
    InvalidMutation,
}

/// Admission verdict for `checked_add` (excluding `int64_column`).
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum CheckedAddVerdict {
    Ok,
    CounterBound,
    InvalidMutation,
}

/// Source of slices returned by `Overlay::slices`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum OverlaySliceSource {
    Overlay,
    FreshEmpty,
    Predecessor,
}

/// Kind of cell found when reading a counter column (`counter_value`).
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum CounterCellKind {
    MissingOrNull,
    Int64,
    Other,
}

/// Result of decoding a counter column (`counter_value`).
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum CounterValueVerdict {
    Value(i64),
    WrongType,
}

/// Uniqueness verdict for schema operations across arms (`unique_schema_ops`).
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SchemaOpVerdict {
    Admit,
    RefusePlain,
    RefuseAtBranch,
}

/// Precheck verdict in `scoped_unique_fits`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ScopedPrecheck {
    Ok,
    InvalidMutation,
    EvidenceMoved,
}

/// Per-holder retention decision in `scoped_unique_fits`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ScopedHolderAction {
    Moved,
    KeepHolder,
    DropChanged,
}

/// Final priority verdict of `scoped_unique_fits`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ScopedFinalVerdict {
    UnreadCounts,
    UnreadHolders,
    EvidenceMoved,
    Fits(bool),
}

/// Write variant tag inspected by `folded_expiry`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum FoldWriteKind {
    Put,
    Delete,
    Erase,
    Other,
}

/// Rebinding a decided batch to `new_pos` requires monotonicity (`new_pos >= current_pos`) and a predecessor (`new_pos > 0`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (new_pos >= current_pos && new_pos > 0),
))]
pub fn log_position_advance_ok(new_pos: u64, current_pos: u64) -> bool {
    new_pos >= current_pos && new_pos > 0
}

/// Selects which slice source `Overlay::slices` reads for a `(table, key)` pair.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Overlay <==> in_overlay_rows,
        out is FreshEmpty <==> (!in_overlay_rows && is_fresh_table),
        out is Predecessor <==> (!in_overlay_rows && !is_fresh_table),
))]
pub fn overlay_table_slices_source(
    in_overlay_rows: bool,
    is_fresh_table: bool,
) -> OverlaySliceSource {
    if in_overlay_rows {
        OverlaySliceSource::Overlay
    } else if is_fresh_table {
        OverlaySliceSource::FreshEmpty
    } else {
        OverlaySliceSource::Predecessor
    }
}

/// Admission gate for a submission whose condition carries a procedure invocation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is EvidenceUnavailable <==> is_recorded,
        out is InvalidMutation <==> (!is_recorded && (!ops_empty || !guards_empty || !on_false_empty || has_fence_lineage)),
        out is Admit <==> (!is_recorded && ops_empty && guards_empty && on_false_empty && !has_fence_lineage),
))]
pub fn procedure_submit_admitted(
    is_recorded: bool,
    ops_empty: bool,
    guards_empty: bool,
    on_false_empty: bool,
    has_fence_lineage: bool,
) -> ProcedureGate {
    if is_recorded {
        ProcedureGate::EvidenceUnavailable
    } else if !ops_empty || !guards_empty || !on_false_empty || has_fence_lineage {
        ProcedureGate::InvalidMutation
    } else {
        ProcedureGate::Admit
    }
}

/// Whether `Overlay::record_define` clears previously buffered rows for the table.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> !evolves,
))]
pub fn overlay_define_clears_rows(evolves: bool) -> bool {
    !evolves
}

/// Whether `Overlay::searchable` refuses a put due to a zero-direction vector on a staged or active index.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (staged_zero || active_zero),
))]
pub fn overlay_searchable_refuses(staged_zero: bool, active_zero: bool) -> bool {
    staged_zero || active_zero
}

/// Whether a table may be named by a typed predicate guard: excludes instant series and bound tables.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (!is_instant_series && !is_bound_table),
))]
pub fn guard_table_admitted(is_instant_series: bool, is_bound_table: bool) -> bool {
    !is_instant_series && !is_bound_table
}

/// Column type admission rule for `int64_column`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ok <==> (column_exists && is_int64),
        out is CounterType <==> (column_exists && !is_int64),
        out is InvalidMutation <==> !column_exists,
))]
pub fn int64_column_verdict(column_exists: bool, is_int64: bool) -> ColumnTypeVerdict {
    if !column_exists {
        ColumnTypeVerdict::InvalidMutation
    } else if is_int64 {
        ColumnTypeVerdict::Ok
    } else {
        ColumnTypeVerdict::CounterType
    }
}

/// Validation of a `BoundedAdd` against table capabilities, bound ordering, and creation units.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is CounterBound <==> (!instant_series && min > max),
        out is InvalidMutation <==> (
            instant_series
            || (min <= max && ((has_expires && !table_expires) || units_count > max_units || any_bad_unit))
        ),
        out is Ok <==> (
            !instant_series
            && min <= max
            && !(has_expires && !table_expires)
            && units_count <= max_units
            && !any_bad_unit
        ),
))]
pub fn checked_add_verdict(
    instant_series: bool,
    min: i64,
    max: i64,
    has_expires: bool,
    table_expires: bool,
    units_count: usize,
    max_units: usize,
    any_bad_unit: bool,
) -> CheckedAddVerdict {
    if instant_series {
        CheckedAddVerdict::InvalidMutation
    } else if min > max {
        CheckedAddVerdict::CounterBound
    } else if (has_expires && !table_expires) || units_count > max_units || any_bad_unit {
        CheckedAddVerdict::InvalidMutation
    } else {
        CheckedAddVerdict::Ok
    }
}

/// Address validity for a row deadline edit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (role_valid && key_len <= max_key_len),
))]
pub fn row_deadline_edit_valid(role_valid: bool, key_len: usize, max_key_len: usize) -> bool {
    role_valid && key_len <= max_key_len
}

/// Decodes a counter cell value: absent or null starts at 0, Int64 keeps its value, any other type fails.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        kind is MissingOrNull ==> (out matches CounterValueVerdict::Value(v) && v == 0i64),
        kind is Int64 ==> (out matches CounterValueVerdict::Value(v) && v == value),
        kind is Other ==> out is WrongType,
))]
pub fn counter_value_verdict(kind: CounterCellKind, value: i64) -> CounterValueVerdict {
    match kind {
        CounterCellKind::MissingOrNull => CounterValueVerdict::Value(0i64),
        CounterCellKind::Int64 => CounterValueVerdict::Value(value),
        CounterCellKind::Other => CounterValueVerdict::WrongType,
    }
}

/// Whether a unique index tuple's arity and column types are admitted (`UniqueTuple::admitted`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (cols_len == vals_len && all_stored),
))]
pub fn unique_tuple_admitted(cols_len: usize, vals_len: usize, all_stored: bool) -> bool {
    cols_len == vals_len && all_stored
}

/// Whether a row holds a unique tuple at the commit instant (`UniqueTuple::held_by`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (valid_contains && live_at && same_place && all_eq),
))]
pub fn unique_tuple_held(
    valid_contains: bool,
    live_at: bool,
    same_place: bool,
    all_eq: bool,
) -> bool {
    valid_contains && live_at && same_place && all_eq
}

/// Duplicate schema-table detection across arms in `unique_schema_ops`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Admit <==> !already_seen,
        out is RefuseAtBranch <==> (already_seen && has_alternative),
        out is RefusePlain <==> (already_seen && !has_alternative),
))]
pub fn unique_schema_table_fresh(already_seen: bool, has_alternative: bool) -> SchemaOpVerdict {
    if !already_seen {
        SchemaOpVerdict::Admit
    } else if has_alternative {
        SchemaOpVerdict::RefuseAtBranch
    } else {
        SchemaOpVerdict::RefusePlain
    }
}

/// Whether a table in `OwnTable::named` resides in the `"sys"` schema.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (is_sys_schema && known_name),
))]
pub fn own_table_of_sys_name(is_sys_schema: bool, known_name: bool) -> bool {
    is_sys_schema && known_name
}

/// Whether `Overlay::replace` needs to read prior stored slices (not needed when replacing `ValidTime::ALWAYS`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> !valid_is_always,
))]
pub fn overlay_replace_reads_prior(valid_is_always: bool) -> bool {
    !valid_is_always
}

/// Validates unit attachments carried by a removal (`admit_removal`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (admitted_row_units && !any_bad_unit),
))]
pub fn removal_units_valid(admitted_row_units: bool, any_bad_unit: bool) -> bool {
    admitted_row_units && !any_bad_unit
}

/// Precheck for `scoped_unique_fits` before reading index counts and holders.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is InvalidMutation <==> (def_changed || (!cut_moved && !def_gen_moved && !label_is_place)),
        out is EvidenceMoved <==> (!def_changed && (cut_moved || def_gen_moved)),
        out is Ok <==> (!def_changed && !cut_moved && !def_gen_moved && label_is_place),
))]
pub fn scoped_unique_cut_valid(
    def_changed: bool,
    cut_moved: bool,
    def_gen_moved: bool,
    label_is_place: bool,
) -> ScopedPrecheck {
    if def_changed {
        ScopedPrecheck::InvalidMutation
    } else if cut_moved || def_gen_moved {
        ScopedPrecheck::EvidenceMoved
    } else if !label_is_place {
        ScopedPrecheck::InvalidMutation
    } else {
        ScopedPrecheck::Ok
    }
}

/// Per-holder retention rule inside `scoped_unique_fits`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Moved <==> !holder_valid,
        out is KeepHolder <==> (holder_valid && !holder_changed),
        out is DropChanged <==> (holder_valid && holder_changed),
))]
pub fn scoped_holder_decision(holder_valid: bool, holder_changed: bool) -> ScopedHolderAction {
    if !holder_valid {
        ScopedHolderAction::Moved
    } else if holder_changed {
        ScopedHolderAction::DropChanged
    } else {
        ScopedHolderAction::KeepHolder
    }
}

/// Final priority verdict for `scoped_unique_fits`: unread counts precede unread holders,
/// which precede moved evidence, before returning whether every tuple fits (`<= 1`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is UnreadCounts <==> unread_counts,
        out is UnreadHolders <==> (!unread_counts && unread_holders),
        out is EvidenceMoved <==> (!unread_counts && !unread_holders && !evidence_matches),
        out is Fits <==> (!unread_counts && !unread_holders && evidence_matches),
        out matches ScopedFinalVerdict::Fits(v) ==> v == fits,
))]
pub fn scoped_final_outcome(
    unread_counts: bool,
    unread_holders: bool,
    evidence_matches: bool,
    fits: bool,
) -> ScopedFinalVerdict {
    if unread_counts {
        ScopedFinalVerdict::UnreadCounts
    } else if unread_holders {
        ScopedFinalVerdict::UnreadHolders
    } else if !evidence_matches {
        ScopedFinalVerdict::EvidenceMoved
    } else {
        ScopedFinalVerdict::Fits(fits)
    }
}

/// Whether a write ends a potentially expired row tracked by `folded_expiry`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (!is_fresh_table && (kind is Put || kind is Delete || (kind is Erase && ends_visible))),
))]
pub fn folded_expiry_write_included(
    kind: FoldWriteKind,
    ends_visible: bool,
    is_fresh_table: bool,
) -> bool {
    if is_fresh_table {
        return false;
    }
    match kind {
        FoldWriteKind::Put | FoldWriteKind::Delete => true,
        FoldWriteKind::Erase => ends_visible,
        FoldWriteKind::Other => false,
    }
}

/// Admission rule for `Mutation::AddOwnerCounter`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (add_valid && commit_time < window_end),
))]
pub fn owner_counter_add_valid(add_valid: bool, commit_time: i64, window_end: i64) -> bool {
    add_valid && commit_time < window_end
}

/// Admission rule for `Mutation::SettleOwnerCounter`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (settlement_valid && ops_len == 1 && !has_alternative),
))]
pub fn owner_counter_settle_valid(
    settlement_valid: bool,
    ops_len: usize,
    has_alternative: bool,
) -> bool {
    settlement_valid && ops_len == 1 && !has_alternative
}

/// Key length validation for `Mutation::SetGlobal`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (key_len >= 1 && key_len <= max_key_bytes),
))]
pub fn set_global_key_valid(key_len: usize, max_key_bytes: usize) -> bool {
    key_len >= 1 && key_len <= max_key_bytes
}

/// Precheck for `Mutation::Retract` table capabilities and key lengths.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (
            !instant_series
            && valid_time
            && place_len >= 1
            && place_len <= max_key_bytes
            && id_len >= 1
            && id_len <= max_key_bytes
        ),
))]
pub fn retract_args_valid(
    instant_series: bool,
    valid_time: bool,
    place_len: usize,
    id_len: usize,
    max_key_bytes: usize,
) -> bool {
    !instant_series
        && valid_time
        && place_len >= 1
        && place_len <= max_key_bytes
        && id_len >= 1
        && id_len <= max_key_bytes
}
