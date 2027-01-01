//! Pure decision steps for column batches and Arrow query arguments.
//!
//! Covers absent-null source detection, filter-slice memory budgets and sliceability,
//! column-batch capacity and appended-slot indexing, unnest capacity and ordinal bounds,
//! contiguous selection prechecks, fragment boundaries, take/copy selection routing,
//! cell-copy bound accumulation, relayout eligibility/compaction/null checks, mixed-result
//! and exact-cell layout matching, conform guards, decimal-128 precision bounds, readable
//! list kind admission, and nullable-join compatibility.
//!
//! `verification/verus/format_col_engine_steps` mounts this file and `rust/crates/columnar` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::arguments_step::{all_of, batch_breach, has_first_row, plus, row_breach};

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: column_charge = RTDB.Read.ColumnCharge.listSpans
pub open spec fn list_span_bytes(pages: nat, slot: nat, logical: nat, spans: nat) -> nat {
    spans + (pages * (slot + logical) + 1024)
}

// lean-link: column_charge = RTDB.Read.ColumnCharge.gatherScratch
pub open spec fn gather_scratch_spec(rows: nat, width: nat, pick: nat, position: nat) -> nat {
    rows * pick + width * position
}
}

/// Both temporary vectors coexist until the gathered batch is built.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> gather_scratch_spec(rows as nat, width as nat, pick as nat, position as nat) <= usize::MAX,
    out matches Some(total) ==> total == gather_scratch_spec(rows as nat, width as nat, pick as nat, position as nat),
))]
pub(crate) fn gather_scratch(rows: usize, width: usize, pick: usize, position: usize) -> Option<usize> {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(rows as int * pick as int >= 0) by(nonlinear_arith)
            requires rows >= 0, pick >= 0;
        assert(width as int * position as int >= 0) by(nonlinear_arith)
            requires width >= 0, position >= 0;
    }
    let Some(picks) = all_of(rows, pick) else { return None };
    let Some(positions) = all_of(width, position) else { return None };
    plus(picks, positions)
}

/// A gather submits the largest request to the budget when the estimate overflows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if width * 256 + 256 <= usize::MAX { width * 256 + 256 } else { usize::MAX as int },
))]
pub(crate) fn gather_header(width: usize) -> usize {
    match column_batch_capacity_bytes(width, 256) {
        Some(header) => header,
        None => usize::MAX,
    }
}

/// Reserve the row spans and the sources together before splitting off the span allocation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> slot + logical <= usize::MAX
        && list_span_bytes(pages as nat, slot as nat, logical as nat, spans as nat) <= usize::MAX,
    out matches Some(total) ==> {
        &&& total == list_span_bytes(pages as nat, slot as nat, logical as nat, spans as nat)
        &&& spans <= total
        &&& total - spans == pages * (slot + logical) + 1024
    },
))]
pub(crate) fn list_span_reservation(pages: usize, slot: usize, logical: usize, spans: usize) -> Option<usize> {
    let Some(width) = plus(slot, logical) else { return None };
    let Some(sources) = all_of(pages, width) else { return None };
    let Some(retained) = plus(sources, 1024) else { return None };
    plus(spans, retained)
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ArgumentAdmission {
    Empty,
    TooTall,
    TooWide,
    Admit,
}

/// A row refusal takes precedence over a column refusal at every frontend.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Empty <==> rows == 0,
        out is TooTall <==> rows > max_rows,
        out is TooWide <==> 0 < rows <= max_rows && columns > max_columns,
        out is Admit <==> 0 < rows <= max_rows && columns <= max_columns,
))]
pub fn admit_arguments(rows: usize, columns: usize, max_rows: usize, max_columns: usize) -> ArgumentAdmission {
    if !has_first_row(rows) { ArgumentAdmission::Empty }
    else if row_breach(rows, max_rows) { ArgumentAdmission::TooTall }
    else if batch_breach(columns, max_columns) { ArgumentAdmission::TooWide }
    else { ArgumentAdmission::Admit }
}

/// Whether a source column represents an absent nullable null placeholder rather than data.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (is_null_type && is_nullable && !is_nothing_logical),
))]
pub fn is_absent_null_source(
    is_null_type: bool,
    is_nullable: bool,
    is_nothing_logical: bool,
) -> bool {
    is_null_type && is_nullable && !is_nothing_logical
}

/// Each run needs a survivor and consecutive runs need a gap.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> 0 < selected < rows,
    out matches Some(runs) ==> {
        &&& runs <= selected
        &&& runs <= rows - selected + 1
        &&& (runs == selected || runs == rows - selected + 1)
    },
))]
pub(crate) fn filter_run_bound(rows: usize, selected: usize) -> Option<usize> {
    if selected == 0 || selected >= rows { return None; }
    let gaps = rows - selected;
    Some(if selected <= gaps { selected } else { gaps + 1 })
}

/// Shared masks amortize the index even when one array alone would walk the mask lazily.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (shared || beneficial)
        && selected * index_bytes + 256 <= usize::MAX
        && runs * run_bytes + 256 <= usize::MAX,
    out matches Some(bytes) ==> {
        &&& bytes >= selected * index_bytes + 256
        &&& bytes >= runs * run_bytes + 256
        &&& (bytes == selected * index_bytes + 256 || bytes == runs * run_bytes + 256)
    },
))]
pub(crate) fn filter_index_bytes(
    shared: bool, beneficial: bool, selected: usize, runs: usize, index_bytes: usize, run_bytes: usize,
) -> Option<usize> {
    if !shared && !beneficial { return None; }
    let Some(indices) = column_batch_capacity_bytes(selected, index_bytes) else { return None; };
    let Some(slices) = column_batch_capacity_bytes(runs, run_bytes) else { return None; };
    Some(if indices >= slices { indices } else { slices })
}

/// Whether a zero-copy filter slice stays within `2 * visible + 4096` backing bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (backing as int <= (visible as int) * 2 + 4096),
))]
pub fn filter_slice_within_budget(backing: usize, visible: usize) -> bool {
    if visible > usize::MAX / 2 {
        return true;
    }
    let doubled = visible * 2;
    if doubled > usize::MAX - 4096 {
        return true;
    }
    backing <= doubled + 4096
}

/// Whether an Arrow column satisfies the fast-path conditions for zero-copy filter slicing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (
            array_len >= batch_len
            && types_match
            && is_scalar
            && !is_null_type
            && !has_nulls
        ),
))]
pub fn filter_arrow_column_sliceable(
    array_len: usize,
    batch_len: usize,
    types_match: bool,
    is_scalar: bool,
    is_null_type: bool,
    has_nulls: bool,
) -> bool {
    array_len >= batch_len && types_match && is_scalar && !is_null_type && !has_nulls
}

/// Checked column-batch header allocation `width * entry_bytes + 256`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(v) ==> (v as int == (width as int) * (entry_bytes as int) + 256),
        out is None <==> ((width as int) * (entry_bytes as int) + 256 > usize::MAX as int),
))]
pub fn column_batch_capacity_bytes(width: usize, entry_bytes: usize) -> Option<usize> {
    let scaled = if entry_bytes == 0 {
        0usize
    } else {
        #[cfg(verus_keep_ghost)]
        proof! {
            vstd::arithmetic::div_mod::lemma_fundamental_div_mod(usize::MAX as int, entry_bytes as int);
            let q = (usize::MAX as int) / (entry_bytes as int);
            let r = (usize::MAX as int) % (entry_bytes as int);
            assert(((width as int) <= q) <==> ((width as int) * (entry_bytes as int) <= (usize::MAX as int))) by (nonlinear_arith)
                requires
                    entry_bytes > 0usize,
                    usize::MAX as int == (entry_bytes as int) * q + r,
                    0 <= r < entry_bytes as int;
        }
        if width > usize::MAX / entry_bytes {
            return None;
        } else {
            width * entry_bytes
        }
    };
    if scaled > usize::MAX - 256 {
        return None;
    }
    Some(scaled + 256)
}

/// Scratch for mixed and scalar result gathering, including field copies and fixed overhead.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> 192 * cells + 8 * field_bytes + 4096 <= usize::MAX,
        out matches Some(bytes) ==> bytes == 192 * cells + 8 * field_bytes + 4096,
))]
pub fn result_scratch_bytes(cells: usize, field_bytes: usize) -> Option<usize> {
    if cells > (usize::MAX - 4096) / 192 { return None; }
    let base = 192 * cells + 4096;
    if field_bytes > (usize::MAX - base) / 8 { return None; }
    Some(base + 8 * field_bytes)
}

/// Maps a column `position` into the trailing `appended` reservation slice, if it belongs there.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(idx) ==> (
            appended_len <= columns_len
            && position >= columns_len - appended_len
            && idx == position - (columns_len - appended_len)
        ),
        out is None <==> (appended_len > columns_len || position < columns_len - appended_len),
))]
pub fn appended_slot_index(
    position: usize,
    columns_len: usize,
    appended_len: usize,
) -> Option<usize> {
    if appended_len > columns_len {
        return None;
    }
    let offset = columns_len - appended_len;
    if position < offset {
        return None;
    }
    Some(position - offset)
}

/// Next doubled capacity for `UnnestRows`, clamped to at least 1 and checked for overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(v) ==> (
            v >= 1
            && v as int == if current == 0 { 1int } else { (current as int) * 2 }
        ),
        out is None <==> ((current as int) * 2 > usize::MAX as int),
))]
pub fn unnest_next_capacity(current: usize) -> Option<usize> {
    if current > usize::MAX / 2 {
        return None;
    }
    let doubled = current * 2;
    Some(if doubled < 1 { 1 } else { doubled })
}

/// Whether an unnest run with optional ordinality stays within signed 32-bit ordinal bounds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (!(ordinality && has_child) || count <= i32::MAX as usize),
))]
pub fn unnest_ordinal_fits(ordinality: bool, has_child: bool, count: usize) -> bool {
    !(ordinality && has_child) || count <= i32::MAX as usize
}

/// Whether `[start, end)` is a nonempty range within a selection of `len` rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (start < end && end <= len),
))]
pub fn selected_rows_contiguous_precheck(start: usize, end: usize, len: usize) -> bool {
    start < end && end <= len
}

/// One side must supply the entire match run and its original column prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (start < end && end <= len && end - start == count && width <= columns),
))]
pub(crate) fn join_span_fits(
    start: usize, end: usize, len: usize, count: usize, width: usize, columns: usize,
) -> bool {
    selected_rows_contiguous_precheck(start, end, len) && end - start == count && width <= columns
}

/// Whether a fragment boundary must be marked between two adjacent cells.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (!already_boundary && !same_source && !same_layout),
))]
pub fn fragment_boundary_needed(
    already_boundary: bool,
    same_source: bool,
    same_layout: bool,
) -> bool {
    !already_boundary && !same_source && !same_layout
}

/// Updates `keep_selection` for an Arrow cell in `take_arrow_rows`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (already_keep || is_nested || (is_null_type && !is_absent)),
))]
pub fn take_row_keeps_selection(
    already_keep: bool,
    is_nested: bool,
    is_null_type: bool,
    is_absent: bool,
) -> bool {
    already_keep || is_nested || (is_null_type && !is_absent)
}

/// Whether `take_arrow_rows` must return a `Selected` column rather than materializing via gather.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (keep_selection || (has_none_source && has_fixed_binary)),
))]
pub fn take_arrow_output_mode(
    keep_selection: bool,
    has_none_source: bool,
    has_fixed_binary: bool,
) -> bool {
    keep_selection || (has_none_source && has_fixed_binary)
}

/// Checked cell-copy reservation accumulation `bound + cell_bytes * 4`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(v) ==> (v as int == (bound as int) + (cell_bytes as int) * 4),
        out is None <==> ((bound as int) + (cell_bytes as int) * 4 > usize::MAX as int),
))]
pub fn cell_copy_bound_step(bound: usize, cell_bytes: usize) -> Option<usize> {
    if cell_bytes > usize::MAX / 4 {
        return None;
    }
    let extra = cell_bytes * 4;
    if bound > usize::MAX - extra {
        return None;
    }
    Some(bound + extra)
}

/// Whether a source column's layout is eligible for Arrow relayout.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (
            !is_nothing
            && (stable_read || (allow_encoded && array_matches_source && stable_encoded))
        ),
))]
pub fn relayout_source_eligible(
    is_nothing: bool,
    stable_read: bool,
    allow_encoded: bool,
    array_matches_source: bool,
    stable_encoded: bool,
) -> bool {
    !is_nothing && (stable_read || (allow_encoded && array_matches_source && stable_encoded))
}

/// Whether a relayout source should be compacted before converting its Arrow layout.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> ((compact_sources || (allow_encoded && has_run_end)) && !is_missing),
))]
pub fn relayout_should_compact(
    compact_sources: bool,
    allow_encoded: bool,
    has_run_end: bool,
    is_missing: bool,
) -> bool {
    (compact_sources || (allow_encoded && has_run_end)) && !is_missing
}

/// Whether an output array's null count is permitted by the target nullability.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (target_nullable || null_count == 0),
))]
pub fn relayout_nulls_permitted(target_nullable: bool, null_count: usize) -> bool {
    target_nullable || null_count == 0
}

/// Whether `copy_mixed_result` has both direct/widened fast-path cells and declined cells.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> ((has_direct || has_widen) && has_declined),
))]
pub fn mixed_result_worthwhile(
    has_direct: bool,
    has_widen: bool,
    has_declined: bool,
) -> bool {
    (has_direct || has_widen) && has_declined
}

/// Validates that a cell matches the exact target Arrow and logical layout in `exact_result_cell`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (
            source_matches_target
            && metadata_matches
            && array_matches_target
            && row < array_len
            && !is_nothing
            && stable_read
            && logical_compatible
        ),
))]
#[allow(clippy::too_many_arguments)]
pub fn exact_cell_layout_matches(
    source_matches_target: bool,
    metadata_matches: bool,
    array_matches_target: bool,
    row: usize,
    array_len: usize,
    is_nothing: bool,
    stable_read: bool,
    logical_compatible: bool,
) -> bool {
    source_matches_target
        && metadata_matches
        && array_matches_target
        && row < array_len
        && !is_nothing
        && stable_read
        && logical_compatible
}

/// Precheck for whether a nested logical type can widen directly into a dense union result leg.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (is_nested_kind && in_target_legs && plain_children && !source_nullable),
))]
pub fn exact_nested_leg_precheck(
    is_nested_kind: bool,
    in_target_legs: bool,
    plain_children: bool,
    source_nullable: bool,
) -> bool {
    is_nested_kind && in_target_legs && plain_children && !source_nullable
}

/// Whether a single-row REE Utf8/Binary column can be conformed in place without copying.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (
            array_len == 1
            && logical_matches
            && type_matches
            && source_meta_empty
            && field_meta_empty
            && child_meta_empty
            && child_is_utf8_or_bin
            && is_non_null
        ),
))]
#[allow(clippy::too_many_arguments)]
pub fn conform_single_ree_eligible(
    array_len: usize,
    logical_matches: bool,
    type_matches: bool,
    source_meta_empty: bool,
    field_meta_empty: bool,
    child_meta_empty: bool,
    child_is_utf8_or_bin: bool,
    is_non_null: bool,
) -> bool {
    array_len == 1
        && logical_matches
        && type_matches
        && source_meta_empty
        && field_meta_empty
        && child_meta_empty
        && child_is_utf8_or_bin
        && is_non_null
}

/// Whether fixed-size list widths agree and are strictly positive in `conform_array`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (width > 0 && width == expected_width && target_width == width && array_width == width),
))]
pub fn conform_fixed_list_valid(
    width: i32,
    expected_width: i32,
    target_width: i32,
    array_width: i32,
) -> bool {
    width > 0 && width == expected_width && target_width == width && array_width == width
}

/// Whether struct column counts agree across array, target field, source logical, and expected logical.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (
            num_cols == target_fields
            && children_len == target_fields
            && expected_len == target_fields
        ),
))]
pub fn conform_struct_widths_match(
    num_cols: usize,
    target_fields: usize,
    children_len: usize,
    expected_len: usize,
) -> bool {
    num_cols == target_fields && children_len == target_fields && expected_len == target_fields
}

/// Whether a decimal-128 value's bit width, unscaled byte length, and declared precision are packable.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (bit_width == 128 && unscaled_len == 16 && 1 <= precision && precision <= 38),
))]
pub fn decimal128_precision_valid(
    bit_width: i32,
    unscaled_len: usize,
    precision: i32,
) -> bool {
    bit_width == 128 && unscaled_len == 16 && 1 <= precision && precision <= 38
}

/// Whether a list or set column's element layout is readable under `readable_list_type`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (child_readable || (numeric_unions && !is_set && numeric_union_readable)),
))]
pub fn readable_list_kind_allowed(
    is_set: bool,
    numeric_unions: bool,
    child_readable: bool,
    numeric_union_readable: bool,
) -> bool {
    child_readable || (numeric_unions && !is_set && numeric_union_readable)
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Materialization<T> {
    AllNull,
    Interleave(T),
    Join(T),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match first {
        None => Materialization::AllNull,
        Some((layout, uniform)) => if uniform {
            Materialization::Interleave(layout)
        } else {
            Materialization::Join(layout)
        },
    },
))]
pub(crate) fn materialization<T>(first: Option<(T, bool)>) -> Materialization<T> {
    match first {
        None => Materialization::AllNull,
        Some((layout, true)) => Materialization::Interleave(layout),
        Some((layout, false)) => Materialization::Join(layout),
    }
}

#[test]
fn materialization_preserves_the_first_present_layout() {
    assert_eq!(materialization::<u8>(None), Materialization::AllNull);
    assert_eq!(materialization(Some((3, true))), Materialization::Interleave(3));
    assert_eq!(materialization(Some((5, false))), Materialization::Join(5));
}

/// Whether a child source can join a nullable interleaved column in `joined_nullable`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (type_matches && meta_matches && logical_matches && can_interleave),
))]
pub fn joined_nullable_child_compatible(
    type_matches: bool,
    meta_matches: bool,
    logical_matches: bool,
    can_interleave: bool,
) -> bool {
    type_matches && meta_matches && logical_matches && can_interleave
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn join_span_requires_a_full_match_run_and_an_available_prefix() {
        assert!(join_span_fits(2, 5, 5, 3, 2, 2));
        assert!(join_span_fits(0, 3, 5, 3, 0, 1));
        assert!(!join_span_fits(2, 5, 5, 2, 2, 2));
        assert!(!join_span_fits(2, 5, 5, 3, 3, 2));
        assert!(!join_span_fits(2, 5, 4, 3, 2, 2));
        assert!(!join_span_fits(2, 2, 5, 0, 2, 2));
        assert!(!join_span_fits(5, 2, 5, 0, 2, 2));
    }

    #[test]
    fn gather_reserves_picks_and_positions_together_and_saturates_only_the_header() {
        assert_eq!(gather_scratch(3, 2, 16, 8), Some(64));
        assert_eq!(gather_scratch(0, 2, usize::MAX, 8), Some(16));
        assert_eq!(gather_scratch(usize::MAX, 0, 2, 8), None);
        assert_eq!(gather_scratch(0, usize::MAX, 16, 2), None);
        assert_eq!(gather_scratch(1, 1, usize::MAX - 8, 8), Some(usize::MAX));
        assert_eq!(gather_scratch(1, 1, usize::MAX - 7, 8), None);
        assert_eq!(gather_header(0), 256);
        assert_eq!(gather_header(usize::MAX / 256 - 1), usize::MAX - 255);
        assert_eq!(gather_header(usize::MAX / 256), usize::MAX);
        assert_eq!(gather_header(usize::MAX), usize::MAX);
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_field && same_type && physical && rows == page_rows),
))]
pub(crate) fn list_page_layout(same_field: bool, same_type: bool, physical: bool, rows: usize, page_rows: usize) -> bool {
    same_field && same_type && physical && rows == page_rows
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_scalar && execution && same_type && same_metadata),
))]
pub(crate) fn active_scalar_matches(same_scalar: bool, execution: bool, same_type: bool, same_metadata: bool) -> bool {
    same_scalar && execution && same_type && same_metadata
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (copyable && !unsigned),
))]
pub(crate) fn plain_result_scalar(copyable: bool, unsigned: bool) -> bool {
    copyable && !unsigned
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_name && same_type && same_metadata),
))]
pub(crate) fn exact_leg_field(same_name: bool, same_type: bool, same_metadata: bool) -> bool {
    same_name && same_type && same_metadata
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (stable && same_legs && same_layout),
))]
pub(crate) fn union_reusable(stable: bool, same_legs: bool, same_layout: bool) -> bool {
    stable && same_legs && same_layout
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (nullable || !null),
))]
pub(crate) fn visible_exact_cell(nullable: bool, null: bool) -> bool {
    nullable || !null
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (selected && !explicit_picks),
))]
pub(crate) fn filter_needs_picks(selected: bool, explicit_picks: bool) -> bool {
    selected && !explicit_picks
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (magnitude < limit),
))]
pub(crate) fn decimal_magnitude_fits(magnitude: u128, limit: u128) -> bool {
    magnitude < limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (supported && !nothing),
))]
pub(crate) fn stable_list_child(supported: bool, nothing: bool) -> bool {
    supported && !nothing
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (copyable && stable),
))]
pub(crate) fn scalar_widen_candidate(copyable: bool, stable: bool) -> bool {
    copyable && stable
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bare && supported),
))]
pub(crate) fn borrowable_field(bare: bool, supported: bool) -> bool {
    bare && supported
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (stable && execution),
))]
pub(crate) fn nested_result_stable(stable: bool, execution: bool) -> bool {
    stable && execution
}

#[test]
fn retained_pages_require_both_layout_and_extent() {
    assert!(list_page_layout(true, true, true, 3, 3));
    assert!(!list_page_layout(true, false, true, 3, 3));
    assert!(!list_page_layout(true, true, true, 2, 3));
}

#[test]
fn decimal_precision_excludes_the_first_power_outside_it() {
    assert!(decimal_magnitude_fits(999, 1000));
    assert!(!decimal_magnitude_fits(1000, 1000));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (sources > 1 && !span),
))]
pub(crate) fn scan_fragments(sources: usize, span: bool) -> bool {
    sources > 1 && !span
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if source == 0 { None } else { child },
))]
pub(crate) fn child_span<T>(source: usize, child: Option<T>) -> Option<T> {
    if source == 0 { None } else { child }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (selected || payload),
))]
pub(crate) fn keep_payload(selected: bool, payload: bool) -> bool {
    selected || payload
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum SliceTurn { Later, Split, Consume }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out == SliceTurn::Later) <==> (start >= boundary),
        (out == SliceTurn::Split) <==> (start < boundary && end > boundary),
        (out == SliceTurn::Consume) <==> (start < boundary && end <= boundary),
))]
pub(crate) fn survivor_turn(start: usize, end: usize, boundary: usize) -> SliceTurn {
    if start >= boundary { SliceTurn::Later }
    else if end > boundary { SliceTurn::Split }
    else { SliceTurn::Consume }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires width > 0,
    ensures out == if each { row / width } else { row % width },
))]
pub(crate) fn repeat_position(each: bool, width: usize, row: usize) -> usize {
    if each { row / width } else { row % width }
}

#[test]
fn survivor_cut_keeps_a_crossing_slice_for_the_next_group() {
    assert_eq!(survivor_turn(3, 5, 3), SliceTurn::Later);
    assert_eq!(survivor_turn(2, 5, 3), SliceTurn::Split);
    assert_eq!(survivor_turn(2, 3, 3), SliceTurn::Consume);
    assert_eq!(repeat_position(true, 3, 7), 2);
    assert_eq!(repeat_position(false, 3, 7), 1);
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (eligible && contains_source),
))]
pub(crate) fn relayout_target(eligible: bool, contains_source: bool) -> bool {
    eligible && contains_source
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (physical && nulls),
))]
pub(crate) fn relayout_matches(physical: bool, nulls: bool) -> bool {
    physical && nulls
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (present || nullable),
))]
pub(crate) fn scalar_pick(present: bool, nullable: bool) -> bool {
    present || nullable
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!physical || !logical),
))]
pub(crate) fn needs_retype(physical: bool, logical: bool) -> bool {
    !physical || !logical
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!missing && (forced || selected < rows)),
))]
pub(crate) fn compact_part(missing: bool, forced: bool, selected: usize, rows: usize) -> bool {
    !missing && (forced || selected < rows)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (null || same_kind),
))]
pub(crate) fn float_run_member(null: bool, same_kind: bool) -> bool {
    null || same_kind
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (uses == 1),
))]
pub(crate) fn move_projected(uses: usize) -> bool {
    uses == 1
}

/// Trailing owners cover exactly the columns after the shared reservation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> appended <= columns,
    out matches Some(shared) ==> shared + appended == columns,
))]
pub(crate) fn shared_projection_prefix(columns: usize, appended: usize) -> Option<usize> {
    columns.checked_sub(appended)
}

#[test]
fn projection_ownership_and_compaction_boundaries() {
    assert_eq!(shared_projection_prefix(4, 0), Some(4));
    assert_eq!(shared_projection_prefix(4, 2), Some(2));
    assert_eq!(shared_projection_prefix(4, 4), Some(0));
    assert_eq!(shared_projection_prefix(4, 5), None);
    assert!(!move_projected(2));
    assert!(move_projected(1));
    assert!(compact_part(false, false, 1, 2));
    assert!(!compact_part(false, false, 2, 2));
    assert!(compact_part(false, true, 2, 2));
    assert!(!compact_part(true, true, 1, 2));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_type && same_metadata),
))]
pub(crate) fn union_leg_matches(same_type: bool, same_metadata: bool) -> bool {
    same_type && same_metadata
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !is_null ==> out == Some(source),
        is_null ==> out == null_leg,
))]
pub(crate) fn scalar_union_leg(source: i8, is_null: bool, null_leg: Option<i8>) -> Option<i8> {
    if is_null { null_leg } else { Some(source) }
}

#[test]
fn union_routing_requires_metadata_and_never_substitutes_a_scalar_for_null() {
    assert!(union_leg_matches(true, true));
    assert!(!union_leg_matches(true, false));
    assert_eq!(scalar_union_leg(3, false, Some(7)), Some(3));
    assert_eq!(scalar_union_leg(3, true, Some(7)), Some(7));
    assert_eq!(scalar_union_leg(3, true, None), None);
}
