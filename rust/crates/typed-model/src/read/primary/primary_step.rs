//! Pure verified decision steps for `read/primary.rs`.
//!
//! Covers columnar plan prechecks, vectorized filter admission, destination and
//! cross-place window bounds, primary-order eligibility, cursor mode matching,
//! row-window slice allowance, examined-end accounting, access-path selection,
//! and budget release calculation.
//!
//! `verification/verus/w9_typed_mem_steps` mounts this file and `rust/crates/typed-model` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Extra trie-block slack beyond page `limit` for primary destination and slice windows.
pub const WINDOW_SLACK: usize = 1024;

/// Access-path classification for `read/primary.rs::answer`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PrimaryAccessPathKind {
    PrimaryKeySeek,
    WholeTable,
    PlaceSeek,
}

/// Checks whether a query's staging, membership, and retention-hold flags allow direct columnar execution.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (staged_empty && !has_membership && !is_retention_hold),
))]
pub fn columnar_plan_precheck(
    staged_empty: bool,
    has_membership: bool,
    is_retention_hold: bool,
) -> bool {
    staged_empty && !has_membership && !is_retention_hold
}

/// Checks whether an optional destination set fits within one primary window (`limit + WINDOW_SLACK`)
/// for an unrestricted reader; restricted readers are never refused by destination count.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        restricted ==> out,
        !restricted ==> (
            out <==> match destinations_len {
                None => true,
                Some(len) => len as int <= limit as int + WINDOW_SLACK as int,
            }
        ),
))]
pub fn destinations_within_window(
    destinations_len: Option<usize>,
    limit: usize,
    restricted: bool,
) -> bool {
    if restricted {
        return true;
    }
    match destinations_len {
        None => true,
        Some(len) => {
            let cap = if limit <= usize::MAX - WINDOW_SLACK {
                limit + WINDOW_SLACK
            } else {
                usize::MAX
            };
            len <= cap
        }
    }
}

/// Checks that `Shape::PrimaryRows` names neither memberships nor place families.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!is_primary_rows || (!has_membership && families_empty)),
))]
pub fn primary_ranges_admitted(
    is_primary_rows: bool,
    has_membership: bool,
    families_empty: bool,
) -> bool {
    !is_primary_rows || (!has_membership && families_empty)
}

/// Checks whether an ordinary `Shape::Rows` order matches physical storage order within one place.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (
            !spans_places
            && !has_membership
            && order_len <= 1usize
            && all_id_cols
            && !has_unit_seek
        ),
))]
pub fn primary_order_eligible(
    spans_places: bool,
    has_membership: bool,
    order_len: usize,
    all_id_cols: bool,
    has_unit_seek: bool,
) -> bool {
    !spans_places && !has_membership && order_len <= 1 && all_id_cols && !has_unit_seek
}

/// Checks whether a parsed primary cursor's valid-start presence matches the table's valid-time mode.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (has_start == temporal),
))]
pub fn primary_cursor_matches_mode(has_start: bool, temporal: bool) -> bool {
    has_start == temporal
}

/// Computes the slice and edit allowance for a `RowWindow` (`limit + WINDOW_SLACK`, saturating).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= WINDOW_SLACK as u64,
        (limit <= usize::MAX - WINDOW_SLACK) ==> out == (limit + WINDOW_SLACK) as u64,
        (limit > usize::MAX - WINDOW_SLACK) ==> out == usize::MAX as u64,
))]
pub fn row_window_allowance(limit: usize) -> u64 {
    let cap = if limit <= usize::MAX - WINDOW_SLACK {
        limit + WINDOW_SLACK
    } else {
        usize::MAX
    };
    cap as u64
}

/// Checks whether a cross-place id-ordered primary read still fits within a single window.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (
            ordered_keys as int <= limit as int + 1int
            && ordered_slices as int <= limit as int + WINDOW_SLACK as int
            && !ends_early
        ),
))]
pub fn cross_place_order_within_window(
    ordered_keys: usize,
    ordered_slices: usize,
    limit: usize,
    ends_early: bool,
) -> bool {
    let key_cap = if limit < usize::MAX { limit + 1 } else { usize::MAX };
    let slice_cap = if limit <= usize::MAX - WINDOW_SLACK {
        limit + WINDOW_SLACK
    } else {
        usize::MAX
    };
    ordered_keys <= key_cap && ordered_slices <= slice_cap && !ends_early
}

/// Computes `examined_end` from `output_end` and whether a lookahead successor row was observed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires output_end < usize::MAX,
    ensures
        has_successor ==> out == output_end + 1usize,
        !has_successor ==> out == output_end,
))]
pub fn prefix_examined_end(output_end: usize, has_successor: bool) -> usize {
    if has_successor {
        output_end + 1
    } else {
        output_end
    }
}

/// Checks whether a `Filter::Prefix` term can be evaluated vectorized over Arrow columns.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (
            (is_id_col && prefix_is_binary)
            || (is_field_utf8 && prefix_is_utf8)
            || (is_field_binary_or_id && prefix_is_binary)
        ),
))]
pub fn vectorized_prefix_admitted(
    is_id_col: bool,
    is_field_utf8: bool,
    is_field_binary_or_id: bool,
    prefix_is_utf8: bool,
    prefix_is_binary: bool,
) -> bool {
    (is_id_col && prefix_is_binary)
        || (is_field_utf8 && prefix_is_utf8)
        || (is_field_binary_or_id && prefix_is_binary)
}

/// Checks whether a `Filter::Contains` term can be evaluated vectorized over Arrow columns.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_units_col && value_is_binary && !is_retention_hold),
))]
pub fn vectorized_contains_admitted(
    is_units_col: bool,
    value_is_binary: bool,
    is_retention_hold: bool,
) -> bool {
    is_units_col && value_is_binary && !is_retention_hold
}

/// Checks whether a scalar `Filter::Compare` or `Filter::In` operand is admitted for vectorized evaluation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (col_supported && (value_is_null || value_matches)),
))]
pub fn vectorized_operand_admitted(
    col_supported: bool,
    value_is_null: bool,
    value_matches: bool,
) -> bool {
    col_supported && (value_is_null || value_matches)
}

/// Checks whether a vectorized filter mask selects every row of `batch` (fast-path clone).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (set_bits == num_rows),
))]
pub fn filter_batch_keeps_all(set_bits: usize, num_rows: usize) -> bool {
    set_bits == num_rows
}

/// Chooses the `AccessPath` reported for a primary row read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is PrimaryKeySeek <==> !has_id_order,
        out is WholeTable <==> (has_id_order && every_place),
        out is PlaceSeek <==> (has_id_order && !every_place),
))]
pub fn choose_primary_access_path(
    has_id_order: bool,
    every_place: bool,
) -> PrimaryAccessPathKind {
    if !has_id_order {
        PrimaryAccessPathKind::PrimaryKeySeek
    } else if every_place {
        PrimaryAccessPathKind::WholeTable
    } else {
        PrimaryAccessPathKind::PlaceSeek
    }
}

/// Returns the per-row byte overhead added when `include_system_from` carries an 8-byte timestamp.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        include_system_from ==> out == 8usize,
        !include_system_from ==> out == 0usize,
))]
pub fn system_from_extra_bytes(include_system_from: bool) -> usize {
    if include_system_from {
        8
    } else {
        0
    }
}

/// Computes the unkept window bytes released back to the request budget after advancing a window.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        window_charge >= kept ==> out == window_charge - kept,
        window_charge < kept ==> out == 0u64,
))]
pub fn unkept_window_release(window_charge: u64, kept: u64) -> u64 {
    if window_charge >= kept {
        window_charge - kept
    } else {
        0
    }
}
