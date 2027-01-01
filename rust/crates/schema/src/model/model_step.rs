//! Pure verified decision steps for `model.rs`.
//!
//! Covers table-definition validation limits, valid-time wire decoding, schema
//! evolution compatibility, total-bound fitting, row-time and key-size checks,
//! unit cardinality limits, and typed scalar/struct admission rules.
//!
//! `verification/verus/w7_typed_mem_steps` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Maximum declared columns per typed table (matches `model::MAX_COLUMNS`).
#[cfg_attr(verus_keep_ghost, verus::internal(open))]
pub const MAX_COLUMNS: usize = 1024;
/// Maximum declared indexes per typed table (matches `model::MAX_INDEXES`).
#[cfg_attr(verus_keep_ghost, verus::internal(open))]
pub const MAX_INDEXES: usize = 64;
/// Maximum byte length of `_id`, `_key_prefix`, or a row unit (matches `model::MAX_KEY_BYTES`).
#[cfg_attr(verus_keep_ghost, verus::internal(open))]
pub const MAX_KEY_BYTES: usize = 1024;
/// The cap on distinct scope keys per mutation.
#[cfg_attr(verus_keep_ghost, verus::internal(open))]
pub const MAX_ROW_UNITS: usize = 64;
/// Maximum stored geometry WKB length in bytes (matches `model::MAX_GEOMETRY_BYTES`).
#[cfg_attr(verus_keep_ghost, verus::internal(open))]
pub const MAX_GEOMETRY_BYTES: usize = 1 << 20;

/// A leading underscore is part of the length but outside the identifier grammar.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> ordinary || (length <= limit && !reserved && after_underscore == Some(true)),
))]
pub(super) fn column_name_admitted(
    length: usize, limit: usize, ordinary: bool, after_underscore: Option<bool>, reserved: bool,
) -> bool {
    if ordinary { return true; }
    matches!(after_underscore, Some(true)) && !reserved && length <= limit
}

pub(super) enum PrimaryShape {
    Misplaced,
    Implicit,
    Empty,
    Columns,
}

/// A declared partition must lead even the implicit key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Misplaced) <==> partition_leads == Some(false),
    (out is Implicit) <==> partition_leads != Some(false) && implicit,
    (out is Empty) <==> partition_leads != Some(false) && !implicit && count == 0,
    (out is Columns) <==> partition_leads != Some(false) && !implicit && count > 0,
))]
pub(super) fn primary_shape_step(partition_leads: Option<bool>, implicit: bool, count: usize) -> PrimaryShape {
    if let Some(false) = partition_leads { return PrimaryShape::Misplaced; }
    if implicit { return PrimaryShape::Implicit; }
    if count == 0 { PrimaryShape::Empty } else { PrimaryShape::Columns }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> fresh && column == Some((false, true)),
))]
pub(super) fn primary_column_step(fresh: bool, column: Option<(bool, bool)>) -> bool {
    match column {
        Some((nullable, ordered)) => fresh && !nullable && ordered,
        None => false,
    }
}

pub(super) enum PrimaryPart {
    Prefix,
    Suffix,
    Invalid,
}

/// Only the leading component routes the row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Invalid) <==> null || !admitted,
    (out is Prefix) <==> !null && admitted && index == 0,
    (out is Suffix) <==> !null && admitted && index > 0,
))]
pub(super) fn primary_part_step(index: usize, null: bool, admitted: bool) -> PrimaryPart {
    if null || !admitted { return PrimaryPart::Invalid; }
    if index == 0 { PrimaryPart::Prefix } else { PrimaryPart::Suffix }
}

/// A key with only a routing component still needs a nonempty row id.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    suffix@.len() == 0 ==> out@ == suffix@.push(0u8),
    suffix@.len() > 0 ==> out@ == suffix@,
))]
pub(super) fn primary_suffix_step(suffix: Vec<u8>) -> Vec<u8> {
    let mut out = suffix;
    if out.is_empty() { out.push(0u8); }
    out
}

/// Pure tag mirroring `model::ValidMode` wire values.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ValidModeTag {
    None,
    Period,
    Instant,
}

/// Decodes a wire `i32` valid-time mode tag (`0 = None`, `1 = Period`, `2 = Instant`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        value == 0i32 <==> out == Some(ValidModeTag::None),
        value == 1i32 <==> out == Some(ValidModeTag::Period),
        value == 2i32 <==> out == Some(ValidModeTag::Instant),
        (value < 0i32 || value > 2i32) <==> out is None,
))]
pub fn valid_mode_from_i32(value: i32) -> Option<ValidModeTag> {
    match value {
        0 => Some(ValidModeTag::None),
        1 => Some(ValidModeTag::Period),
        2 => Some(ValidModeTag::Instant),
        _ => None,
    }
}

/// Converts a legacy boolean valid-time flag into its `ValidModeTag`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        period ==> out is Period,
        !period ==> out is None,
))]
pub fn valid_mode_from_bool(period: bool) -> ValidModeTag {
    if period {
        ValidModeTag::Period
    } else {
        ValidModeTag::None
    }
}

/// Checks whether a stored WKB geometry payload lies within `MAX_GEOMETRY_BYTES`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> len <= MAX_GEOMETRY_BYTES,
))]
pub fn geometry_bytes_within_limit(len: usize) -> bool {
    len <= MAX_GEOMETRY_BYTES
}

/// Checks whether declared vector dimensions are in `1..=maximum`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (dims >= 1u16 && dims <= maximum),
))]
pub fn vector_dims_valid(dims: u16, maximum: u16) -> bool {
    dims >= 1 && dims <= maximum
}

/// Checks whether a column definition can hold a stored scope label key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_binary_or_id && backfill_is_none_or_null),
))]
pub fn column_has_stored_label_key(is_binary_or_id: bool, backfill_is_none_or_null: bool) -> bool {
    is_binary_or_id && backfill_is_none_or_null
}

/// Verdict for `TableDef::check_row_times`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RowTimesVerdict {
    Ok,
    NoValidTime,
    NoLifetime,
}

/// Checks whether a row's valid-time and expiry fields agree with its table definition.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is NoValidTime <==> (!has_valid_time && !valid_is_always),
        out is NoLifetime <==> ((has_valid_time || valid_is_always) && !has_expires && expires_is_some),
        out is Ok <==> ((has_valid_time || valid_is_always) && (has_expires || !expires_is_some)),
))]
pub fn row_times_verdict(
    has_valid_time: bool,
    valid_is_always: bool,
    has_expires: bool,
    expires_is_some: bool,
) -> RowTimesVerdict {
    if !has_valid_time && !valid_is_always {
        RowTimesVerdict::NoValidTime
    } else if !has_expires && expires_is_some {
        RowTimesVerdict::NoLifetime
    } else {
        RowTimesVerdict::Ok
    }
}

/// Verdict for table-level header compatibility during schema evolution.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EvolutionHeaderVerdict {
    Ok,
    DifferentTable,
    ValidModeChanged,
    LifetimeRemoved,
    PlacementChanged,
}

/// Validates immutable table-level attributes across a schema evolution.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is DifferentTable <==> !same_table,
        out is ValidModeChanged <==> (same_table && !same_valid_mode),
        out is LifetimeRemoved <==> (same_table && same_valid_mode && current_expires && !next_expires),
        out is PlacementChanged <==> (same_table && same_valid_mode && !(current_expires && !next_expires) && !same_partition_by),
        out is Ok <==> (same_table && same_valid_mode && !(current_expires && !next_expires) && same_partition_by),
))]
pub fn table_evolution_header_verdict(
    same_table: bool,
    same_valid_mode: bool,
    current_expires: bool,
    next_expires: bool,
    same_partition_by: bool,
) -> EvolutionHeaderVerdict {
    if !same_table {
        EvolutionHeaderVerdict::DifferentTable
    } else if !same_valid_mode {
        EvolutionHeaderVerdict::ValidModeChanged
    } else if current_expires && !next_expires {
        EvolutionHeaderVerdict::LifetimeRemoved
    } else if !same_partition_by {
        EvolutionHeaderVerdict::PlacementChanged
    } else {
        EvolutionHeaderVerdict::Ok
    }
}

/// Verdict for one existing column during schema evolution.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeptColumnVerdict {
    Ok,
    Removed,
    TypeChanged,
    BecameRequired,
    BackfillChanged,
}

/// Validates evolution rules for a column present in the current definition.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Removed <==> !exists_in_next,
        out is TypeChanged <==> (exists_in_next && !same_ty),
        out is BecameRequired <==> (exists_in_next && same_ty && current_nullable && !next_nullable),
        out is BackfillChanged <==> (exists_in_next && same_ty && !(current_nullable && !next_nullable) && next_has_backfill && !same_backfill),
        out is Ok <==> (exists_in_next && same_ty && !(current_nullable && !next_nullable) && (!next_has_backfill || same_backfill)),
))]
pub fn kept_column_evolution_verdict(
    exists_in_next: bool,
    same_ty: bool,
    current_nullable: bool,
    next_nullable: bool,
    next_has_backfill: bool,
    same_backfill: bool,
) -> KeptColumnVerdict {
    if !exists_in_next {
        KeptColumnVerdict::Removed
    } else if !same_ty {
        KeptColumnVerdict::TypeChanged
    } else if current_nullable && !next_nullable {
        KeptColumnVerdict::BecameRequired
    } else if next_has_backfill && !same_backfill {
        KeptColumnVerdict::BackfillChanged
    } else {
        KeptColumnVerdict::Ok
    }
}

/// Checks whether a newly added column is either nullable or has a non-null backfill.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (nullable || has_non_null_backfill),
))]
pub fn added_column_evolution_ok(nullable: bool, has_non_null_backfill: bool) -> bool {
    nullable || has_non_null_backfill
}

/// Checks whether an instant-series table definition conforms to its fixed sample schema.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (
            (col_count == 2usize || (col_count == 3usize && accepted_micros_ok))
            && value_and_label_ok
            && indexes_empty
        ),
))]
pub fn instant_series_schema_valid(
    col_count: usize,
    accepted_micros_ok: bool,
    value_and_label_ok: bool,
    indexes_empty: bool,
) -> bool {
    (col_count == 2 || (col_count == 3 && accepted_micros_ok))
        && value_and_label_ok
        && indexes_empty
}

/// Checks whether a table's declared column and index counts lie within global limits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (columns_len <= MAX_COLUMNS && indexes_len <= MAX_INDEXES),
))]
pub fn table_bounds_within_limits(columns_len: usize, indexes_len: usize) -> bool {
    columns_len <= MAX_COLUMNS && indexes_len <= MAX_INDEXES
}

/// Policy verdict for a `Total` index declaration.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TotalIndexPolicyVerdict {
    Ok,
    FoldingRequiresExpiryOnly,
    GroupedKeptTotalCannotBind,
}

/// Checks folding-expiry and bounded-grouped-kept-total invariants for a `Total` index.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is FoldingRequiresExpiryOnly <==> (on_expire_fold && (!table_expires || table_valid_time)),
        out is GroupedKeptTotalCannotBind <==> (
            !(on_expire_fold && (!table_expires || table_valid_time))
            && (keeps_erased || on_expire_fold)
            && has_group_or_sum
            && has_bound
        ),
        out is Ok <==> (
            !(on_expire_fold && (!table_expires || table_valid_time))
            && !((keeps_erased || on_expire_fold) && has_group_or_sum && has_bound)
        ),
))]
pub fn total_index_policy_verdict(
    on_expire_fold: bool,
    table_expires: bool,
    table_valid_time: bool,
    keeps_erased: bool,
    has_group_or_sum: bool,
    has_bound: bool,
) -> TotalIndexPolicyVerdict {
    if on_expire_fold && (!table_expires || table_valid_time) {
        TotalIndexPolicyVerdict::FoldingRequiresExpiryOnly
    } else if (keeps_erased || on_expire_fold) && has_group_or_sum && has_bound {
        TotalIndexPolicyVerdict::GroupedKeptTotalCannotBind
    } else {
        TotalIndexPolicyVerdict::Ok
    }
}

/// Checks whether a definition begins the bound of an index: it bounds the index, and the definition before it did not.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bounds_next && !bounded_before),
))]
pub(super) fn bound_begins(bounds_next: bool, bounded_before: bool) -> bool {
    bounds_next && !bounded_before
}

/// Checks whether a row version written at `written` predates a column added at `added_at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> match added_at {
            Some(a) => match written {
                Some(w) => w < a,
                None => true,
            },
            None => false,
        },
))]
pub fn column_predates_version(added_at: Option<u64>, written: Option<u64>) -> bool {
    match added_at {
        Some(a) => match written {
            Some(w) => w < a,
            None => true,
        },
        None => false,
    }
}

/// Checks whether a row's `_id` and `_key_prefix` lengths are non-empty and within `MAX_KEY_BYTES`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (
            id_len > 0usize && id_len <= MAX_KEY_BYTES
            && place_len > 0usize && place_len <= MAX_KEY_BYTES
        ),
))]
pub fn row_key_sizes_valid(id_len: usize, place_len: usize) -> bool {
    id_len > 0 && id_len <= MAX_KEY_BYTES && place_len > 0 && place_len <= MAX_KEY_BYTES
}

/// A row may carry the full allowance of distinct scope keys.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> count <= MAX_ROW_UNITS))]
pub fn row_unit_count_valid(count: usize) -> bool {
    count <= MAX_ROW_UNITS
}

/// Checks whether a single row unit byte length is non-empty and within `MAX_KEY_BYTES`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (len > 0usize && len <= MAX_KEY_BYTES),
))]
pub fn row_unit_len_valid(len: usize) -> bool {
    len > 0 && len <= MAX_KEY_BYTES
}

/// Verdict for one declared column during `Row::conforms`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RowColumnVerdict {
    Ok,
    NullNotAllowed,
    TypeMismatch,
}

/// Decides whether a row's cell value is admitted for a declared column.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is NullNotAllowed <==> (is_missing_or_null && !nullable),
        out is TypeMismatch <==> (!is_missing_or_null && !admits),
        out is Ok <==> ((is_missing_or_null && nullable) || (!is_missing_or_null && admits)),
))]
pub fn row_column_admission_verdict(
    is_missing_or_null: bool,
    nullable: bool,
    admits: bool,
) -> RowColumnVerdict {
    if is_missing_or_null {
        if nullable {
            RowColumnVerdict::Ok
        } else {
            RowColumnVerdict::NullNotAllowed
        }
    } else if !admits {
        RowColumnVerdict::TypeMismatch
    } else {
        RowColumnVerdict::Ok
    }
}

/// Checks whether a struct field value fits its `FieldType` (explicit `Value::Null` is never valid).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (
            (!is_present && nullable)
            || (is_present && !is_null && inner_fits)
        ),
))]
pub fn struct_field_fits(
    is_present: bool,
    is_null: bool,
    nullable: bool,
    inner_fits: bool,
) -> bool {
    if !is_present {
        nullable
    } else if is_null {
        false
    } else {
        inner_fits
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (sum && max <= i64::MAX as u64 && distinct && scoped),
))]
pub(super) fn bound_fits(sum: bool, max: u64, distinct: bool, scoped: bool) -> bool {
    sum && max <= i64::MAX as u64 && distinct && scoped
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (count == distinct),
))]
pub(super) fn unique_declarations(count: usize, distinct: usize) -> bool {
    count == distinct
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (columns && indexes),
))]
pub(super) fn names_valid(columns: bool, indexes: bool) -> bool {
    columns && indexes
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bound && grouped && sums),
))]
pub(super) fn total_fields_valid(bound: bool, grouped: bool, sums: bool) -> bool {
    bound && grouped && sums
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (column && filters),
))]
pub(super) fn secondary_fields_valid(column: bool, filters: bool) -> bool {
    column && filters
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (count > 0 && ordered),
))]
pub(super) fn ordered_index_valid(count: usize, ordered: bool) -> bool {
    count > 0 && ordered
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (ordinal <= length),
))]
pub(super) fn stage_fits(ordinal: usize, length: usize) -> bool {
    ordinal <= length
}
