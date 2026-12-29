//! Pure verified decision and memory-bound steps for `batch_ipc.rs`.
//!
//! Covers schema column-count parity, frame-range splitting mode, slice vs.
//! compact selection, IPC scratch/schema/column reservation arithmetic,
//! inline schema emission gating, fragment dispatch, and compact stream
//! page-count validation.
//!
//! `verification/verus/w8_ffc_steps` mounts this file and `rust/crates/format` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a batch's column count matches a registered wire schema's column layout count.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (batch_cols == layout_cols),
))]
pub fn schema_column_count_matches(batch_cols: usize, layout_cols: usize) -> bool {
    batch_cols == layout_cols
}

/// A packed column must cover the batch and preserve both parts of its registered layout.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (array_rows == batch_rows && same_field && same_logical),
))]
pub fn schema_column_matches(array_rows: usize, batch_rows: usize, same_field: bool, same_logical: bool) -> bool {
    array_rows == batch_rows && same_field && same_logical
}

/// Whether batch encoding emits one whole frame or computes selected-column split boundaries.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum FrameRangeMode {
    SingleFrame,
    SplitSelected,
}

/// Chooses between emitting a single frame and splitting across selected column boundaries.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is SingleFrame <==> (batch_len == 0usize || !has_selected),
        out is SplitSelected <==> (batch_len > 0usize && has_selected),
))]
pub fn frame_range_mode(batch_len: usize, has_selected: bool) -> FrameRangeMode {
    if batch_len == 0 || !has_selected {
        FrameRangeMode::SingleFrame
    } else {
        FrameRangeMode::SplitSelected
    }
}

/// Tightens a running per-frame row ceiling with a column's run-end maximum.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= current && out <= candidate,
        out == current || out == candidate,
))]
pub fn narrow_frame_limit(current: usize, candidate: usize) -> usize {
    if candidate < current {
        candidate
    } else {
        current
    }
}

/// How `frame_slice` handles an Arrow array for a frame row window.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SliceStrategy {
    WholeArray,
    ZeroCopySlice,
    CompactNested,
}

/// Selects whole-array reuse, zero-copy flat slicing, or nested compaction for a frame slice.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is WholeArray <==> (rows_len == array_len),
        out is ZeroCopySlice <==> (rows_len != array_len && !nested),
        out is CompactNested <==> (rows_len != array_len && nested),
))]
pub fn slice_strategy(rows_len: usize, array_len: usize, nested: bool) -> SliceStrategy {
    if rows_len == array_len {
        SliceStrategy::WholeArray
    } else if !nested {
        SliceStrategy::ZeroCopySlice
    } else {
        SliceStrategy::CompactNested
    }
}

/// Accumulates `bound + column_bytes * 4` for IPC encoding scratch reservation without overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> total as int == bound as int + column_bytes as int * 4,
        out is None ==> bound as int + column_bytes as int * 4 > usize::MAX as int,
))]
pub fn scratch_bound_step(bound: usize, column_bytes: usize) -> Option<usize> {
    let scaled = match column_bytes.checked_mul(4) {
        Some(v) => v,
        None => return None,
    };
    bound.checked_add(scaled)
}

/// Only a failed append truncates the output, preserving every completed frame.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        failed ==> out == Some(prefix),
        !failed ==> out is None,
))]
pub fn frame_rollback(prefix: usize, failed: bool) -> Option<usize> {
    if failed { Some(prefix) } else { None }
}

/// A copied array no longer has the original slice's encoded body size.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        same_array ==> out == body,
        !same_array ==> out is None,
))]
pub fn retained_slice_body(body: Option<usize>, same_array: bool) -> Option<usize> {
    if same_array { body } else { None }
}

/// Only the first occurrence in a self-contained stream needs a definition.
/// Without an emission set the caller supplies the schema registry separately.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (already_emitted == Some(false)),
))]
pub fn inline_schema_needed(already_emitted: Option<bool>) -> bool {
    matches!(already_emitted, Some(false))
}

/// Conservative scratch reservation bound for decoding an inline compact schema message: `schema_len * 16 + 8192`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> total as int == schema_len as int * 16 + 8192,
        out is None ==> schema_len as int * 16 + 8192 > usize::MAX as int,
))]
pub fn compact_schema_scratch_bound(schema_len: usize) -> Option<usize> {
    let scaled = match schema_len.checked_mul(16) {
        Some(v) => v,
        None => return None,
    };
    scaled.checked_add(8192)
}

/// Decoder dispatch across compact Schema-ID frames, retained IPC frames, and copied IPC frames.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum FragmentDispatch {
    Compact,
    Retained,
    Copied,
}

/// Routes a length-prefixed fragment frame to its decoder path.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Compact <==> is_compact,
        out is Retained <==> (!is_compact && retain),
        out is Copied <==> (!is_compact && !retain),
))]
pub fn fragment_dispatch(is_compact: bool, retain: bool) -> FragmentDispatch {
    if is_compact {
        FragmentDispatch::Compact
    } else if retain {
        FragmentDispatch::Retained
    } else {
        FragmentDispatch::Copied
    }
}

/// Whether a decoded compact fragment stream carries at least one record-batch page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (page_count > 0usize),
))]
pub fn compact_stream_has_pages(page_count: usize) -> bool {
    page_count > 0
}

/// Base reservation bound for a decoded `ColumnBatch`: `num_columns * column_size + 256`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> total as int == num_columns as int * column_size as int + 256,
        out is None ==> num_columns as int * column_size as int + 256 > usize::MAX as int,
))]
pub fn batch_base_reservation(num_columns: usize, column_size: usize) -> Option<usize> {
    let cols = match num_columns.checked_mul(column_size) {
        Some(v) => v,
        None => return None,
    };
    cols.checked_add(256)
}

/// Pre-decode reservation bound for one fragment column: `field_size * 2 + logical_bytes * 32 + 512`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total)
            ==> total as int == field_size as int * 2 + logical_bytes as int * 32 + 512,
        out is None
            ==> field_size as int * 2 + logical_bytes as int * 32 + 512 > usize::MAX as int,
))]
pub fn column_decode_bound(field_size: usize, logical_bytes: usize) -> Option<usize> {
    let field_part = match field_size.checked_mul(2) {
        Some(v) => v,
        None => return None,
    };
    let logical_part = match logical_bytes.checked_mul(32) {
        Some(v) => v,
        None => return None,
    };
    let sum = match field_part.checked_add(logical_part) {
        Some(v) => v,
        None => return None,
    };
    sum.checked_add(512)
}

/// Settled retained memory charge for one decoded fragment column.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total)
            ==> total as int == logical_bytes as int + field_size as int + 512
                + (if nested { reservation_arc_size as int } else { 0 }),
        out is None
            ==> logical_bytes as int + field_size as int + 512
                + (if nested { reservation_arc_size as int } else { 0 }) > usize::MAX as int,
))]
pub fn column_settled_bytes(
    logical_bytes: usize,
    field_size: usize,
    nested: bool,
    reservation_arc_size: usize,
) -> Option<usize> {
    let base = match logical_bytes.checked_add(field_size) {
        Some(v) => v,
        None => return None,
    };
    let backing = if nested { reservation_arc_size } else { 0 };
    let overhead = match 512usize.checked_add(backing) {
        Some(v) => v,
        None => return None,
    };
    base.checked_add(overhead)
}
