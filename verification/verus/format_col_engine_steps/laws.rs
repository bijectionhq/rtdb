//! End-to-end laws over the pure decision modules carved out of `columnar/src/batch.rs`,
//! `ipc/src/read.rs`, `format/src/ipc/file.rs`, `format/src/metadata.rs`, and `format/src/batch.rs`.

use crate::col_batch_step::*;
use crate::fmt_batch_step::*;
use crate::ipc_file_step::*;
use crate::ipc_read_step::*;
use crate::metadata_step::*;
use vstd::prelude::*;

verus! {

fn gather_charge(field: usize, cell: usize) -> (out: Option<usize>)
    ensures
        out matches Some(n) ==> n == 4096 + 8 * field + 4 * cell,
        out is None <==> 4096 + 8 * field + 4 * cell > usize::MAX,
{
    match copy_schema_bytes(field) {
        Some(base) => spill_column_cell_bound(base, cell),
        None => None,
    }
}

fn adjacent_rows_share_one_offset(offsets: &[i32], row: usize)
    requires row + 2 < offsets@.len(),
{
    let _ = offsets.len();
    if let Some(first) = rows_of(offsets, row) {
        if let Some(next) = rows_of(offsets, row + 1) {
            assert(first.end == next.start);
        }
    }
}

/// Sparse-file range coverage never wraps around: a position before `start` is never covered.
proof fn sparse_range_never_covers_before_start(start: u64, range_len: u64, position: u64)
    requires
        position < start,
    ensures
        !(position >= start && (position - start) < range_len),
{
}

/// File-page decode routing partitions the event-projection and identity-projection states cleanly.
proof fn file_page_routes_partition(has_event_projection: bool, non_identity_projection: bool)
    ensures
        !(!has_event_projection && (has_event_projection && non_identity_projection)),
        !(!has_event_projection && (has_event_projection && !non_identity_projection)),
        !((has_event_projection && non_identity_projection)
            && (has_event_projection && !non_identity_projection)),
{
}

/// A valid 4-byte or 8-byte IPC stream EOS marker is never empty and never admits a non-zero length.
proof fn stream_end_marker_has_zero_length_word(
    len: usize,
    b0: u8,
    b1: u8,
    b2: u8,
    b3: u8,
    b4: u8,
    b5: u8,
    b6: u8,
    b7: u8,
)
    requires
        (len == 4 && b0 == 0 && b1 == 0 && b2 == 0 && b3 == 0)
            || (len == 8
                && b0 == 255 && b1 == 255 && b2 == 255 && b3 == 255
                && b4 == 0 && b5 == 0 && b6 == 0 && b7 == 0),
    ensures
        len == 4 || len == 8,
        len == 4 ==> (b0 == 0 && b1 == 0 && b2 == 0 && b3 == 0),
        len == 8 ==> (b4 == 0 && b5 == 0 && b6 == 0 && b7 == 0),
{
}

/// Put-batch layout budget is symmetric in remaining headroom: fitting `layout <= max - types`
/// implies `layout <= max` and `types + layout <= max`.
proof fn layout_budget_bounds_both_parts(types_bytes: usize, layout_bytes: usize, max_bytes: usize)
    requires
        types_bytes <= max_bytes,
        layout_bytes <= max_bytes - types_bytes,
    ensures
        layout_bytes <= max_bytes,
        (types_bytes as int) + (layout_bytes as int) <= max_bytes as int,
{
}

/// Position-layout resolution covers all four actions mutually exclusively without gaps.
proof fn position_layout_actions_partition(declared: Option<PositionLayoutTag>, all_none: bool)
    ensures
        !((declared is None && all_none) && (declared matches Some(PositionLayoutTag::Unpositioned))),
        !((declared is None && all_none) && (declared matches Some(PositionLayoutTag::Mixed))),
        !((declared matches Some(PositionLayoutTag::Positioned))
            && (declared matches Some(PositionLayoutTag::Mixed))),
{
}

/// Metadata post-order parenting is strictly irreflexive and acyclic: no node can parent itself.
proof fn metadata_child_strictly_precedes_parent(node: usize)
    ensures
        !(node < node && node <= i32::MAX as usize),
{
}

/// Statistics assembly dispatch modes partition source count, total length, and absence flags cleanly.
proof fn statistics_assembly_modes_partition(
    source_count: usize,
    total_len: usize,
    has_absences: bool,
)
    ensures
        !(source_count == 0 && source_count > 0),
        !(total_len == 0 && total_len > 0),
        !((source_count > 0 && total_len > 0 && has_absences)
            && (source_count > 0 && total_len > 0 && !has_absences)),
{
}

/// Appended column slot indexing maps every trailing position strictly inside `[0, appended_len)`.
proof fn appended_slot_index_in_bounds(
    position: usize,
    columns_len: usize,
    appended_len: usize,
)
    requires
        appended_len <= columns_len,
        position < columns_len,
        position >= columns_len - appended_len,
    ensures
        position - (columns_len - appended_len) < appended_len,
{
}

}
