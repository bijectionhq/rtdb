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

/// A sparse range cannot cover a position before its first byte, even if its end would overflow.
fn sparse_range_never_covers_before_start(start: u64, range_len: u64, position: u64) -> (covered: bool)
    requires position < start,
    ensures !covered,
{
    sparse_range_covers(start, range_len, position)
}

/// A projected page needs selection exactly when its projection changes the columns.
fn file_page_routes_partition(has_event_projection: bool, non_identity_projection: bool) -> (route: FilePageRoute)
    ensures
        route is FullPage <==> !has_event_projection,
        route is SelectDecoded <==> has_event_projection && non_identity_projection,
        route is DirectProjected <==> has_event_projection && !non_identity_projection,
{
    file_page_decode_route(has_event_projection, non_identity_projection)
}

/// Every accepted end marker has a zero length word, including after a continuation marker.
fn stream_end_marker_has_zero_length_word(
    len: usize,
    b0: u8,
    b1: u8,
    b2: u8,
    b3: u8,
    b4: u8,
    b5: u8,
    b6: u8,
    b7: u8,
) -> (accepted: bool)
    ensures
        accepted <==> (len == 4 && b0 == 0 && b1 == 0 && b2 == 0 && b3 == 0)
            || (len == 8
                && b0 == 255 && b1 == 255 && b2 == 255 && b3 == 255
                && b4 == 0 && b5 == 0 && b6 == 0 && b7 == 0),
{
    is_stream_end_marker(len, b0, b1, b2, b3, b4, b5, b6, b7)
}

/// The mathematical sum determines admission, including when the machine sum would overflow.
fn layout_budget_bounds_both_parts(types_bytes: usize, layout_bytes: usize, max_bytes: usize) -> (fits: bool)
    ensures
        fits <==> types_bytes + layout_bytes <= max_bytes,
        fits ==> layout_bytes <= max_bytes && types_bytes <= max_bytes,
{
    layout_fits_budget(types_bytes, layout_bytes, max_bytes)
}

/// The row scan decides the action only when the layout is undeclared.
fn position_layout_actions_partition(declared: Option<PositionLayoutTag>, all_none: bool) -> (action: PositionLayoutAction)
    ensures
        action is Omit <==> declared is None && all_none,
        action is CheckUnpositioned <==> (declared matches Some(PositionLayoutTag::Unpositioned)),
        action is EncodePositioned <==> (declared matches Some(PositionLayoutTag::Positioned))
            || (declared is None && !all_none),
        action is EncodeMixed <==> (declared matches Some(PositionLayoutTag::Mixed)),
{
    resolve_position_layout(declared, all_none)
}

/// Every admitted edge goes forward in post-order, ruling out self-parenting and cycles.
fn metadata_child_strictly_precedes_parent(child: usize, parent: usize) -> (allowed: bool)
    ensures allowed <==> child < parent && child <= i32::MAX as usize,
{
    child_precedes_parent(child, parent)
}

/// Absences affect the copy path only when there are sources and rows to assemble.
fn statistics_assembly_modes_partition(
    source_count: usize,
    total_len: usize,
    has_absences: bool,
) -> (mode: AssemblyMode)
    ensures
        mode is AllNull <==> source_count == 0,
        mode is Empty <==> source_count > 0 && total_len == 0,
        mode is Nullable <==> source_count > 0 && total_len > 0 && has_absences,
        mode is Selected <==> source_count > 0 && total_len > 0 && !has_absences,
{
    statistics_assembly_mode(source_count, total_len, has_absences)
}

/// Every trailing column maps to its own slot inside the appended reservation.
fn appended_slot_index_in_bounds(
    position: usize,
    columns_len: usize,
    appended_len: usize,
) -> (slot: Option<usize>)
    requires
        appended_len <= columns_len,
        position < columns_len,
        position >= columns_len - appended_len,
    ensures
        slot matches Some(index) && index == position - (columns_len - appended_len) && index < appended_len,
{
    appended_slot_index(position, columns_len, appended_len)
}

}
