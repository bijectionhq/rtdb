//! Pure, self-contained Verus-verified decision steps for `typed/src/judge.rs`.
//!
//! Kept free of `sha2`, `uuid`, and crate-internal imports so both Cargo Verus and
//! `verification/verus/typed_fold_core_steps` mount this file directly.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Column type admission verdict for `int64_column`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ColumnTypeVerdict {
    Ok,
    CounterType,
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

/// Address validity for a row deadline edit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (role_valid && key_len <= max_key_len),
))]
pub fn row_deadline_edit_valid(role_valid: bool, key_len: usize, max_key_len: usize) -> bool {
    role_valid && key_len <= max_key_len
}

/// Whether a unique index tuple's arity and column types are admitted (`admits_tuple`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (cols_len == vals_len && all_stored),
))]
pub fn unique_tuple_admitted(cols_len: usize, vals_len: usize, all_stored: bool) -> bool {
    cols_len == vals_len && all_stored
}

/// Whether a table in `OwnTable::named` is in the engine's own schema.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (is_own_schema && known_name),
))]
pub fn own_table_of_name(is_own_schema: bool, known_name: bool) -> bool {
    is_own_schema && known_name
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
        out <==> (settlement_valid && ops_len == 1),
))]
pub fn owner_counter_settle_valid(
    settlement_valid: bool,
    ops_len: usize,
) -> bool {
    settlement_valid && ops_len == 1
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
