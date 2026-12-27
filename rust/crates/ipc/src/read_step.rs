//! Pure verified decision steps of the readers of Arrow files and streams.
//!
//! Covers retained block-slice acceptance, identity projection checks, native metadata version matching,
//! normalized-header decode routing, stream body alignment and copy policy,
//! ZSTD compression expansion checks, EOS marker validation, schema-less frame filtering,
//! and post-normalization layout preservation.
//!
//! `verification/verus/format_col_engine_steps` mounts this file and `rust/crates/ipc` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Routing choice for decoding a block whose metadata header may have been normalized.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum NormalizedHeaderRoute {
    UseOriginal,
    DirectZeroCopy,
    RewriteHeader,
}

/// Handling choice for a retained IPC stream message body slice.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum StreamBodyAction {
    Empty,
    BorrowAligned,
    CopyUnaligned,
}

/// Backing kind of an `OwnedStream` contiguous source.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum StreamSourceKind {
    Borrowed,
    Bytes,
    Buffer,
}

/// Whether `RangeReader::block_slice` may return the retained bytes directly without copying.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (record && !range_empty && got_len == expected_len && align_offset == 0),
))]
pub fn block_slice_accepted(
    record: bool,
    range_empty: bool,
    got_len: usize,
    expected_len: usize,
    align_offset: usize,
) -> bool {
    record && !range_empty && got_len == expected_len && align_offset == 0
}

/// Whether a column projection leaves every schema column in original order with no repeats.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (!has_output_columns && input_matches_range),
))]
pub fn projection_is_identity(has_output_columns: bool, input_matches_range: bool) -> bool {
    !has_output_columns && input_matches_range
}

/// Whether a block message version is native to the file footer (exact match or V1 footer).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (message_matches_footer || footer_is_v1),
))]
pub fn version_is_native(message_matches_footer: bool, footer_is_v1: bool) -> bool {
    message_matches_footer || footer_is_v1
}

/// Selects how `FilePages::decode_prepared_header` applies an optional normalized header.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is UseOriginal <==> !has_normalized,
        out is DirectZeroCopy <==> (has_normalized && dictionaries_empty),
        out is RewriteHeader <==> (has_normalized && !dictionaries_empty),
))]
pub fn normalized_header_route(
    has_normalized: bool,
    dictionaries_empty: bool,
) -> NormalizedHeaderRoute {
    if !has_normalized {
        NormalizedHeaderRoute::UseOriginal
    } else if dictionaries_empty {
        NormalizedHeaderRoute::DirectZeroCopy
    } else {
        NormalizedHeaderRoute::RewriteHeader
    }
}

/// Whether a block's FlatBuffer message matches its footer body length and expected header kind.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (declared_body_len == actual_body_len && expected_header_present),
))]
pub fn block_message_matches(
    declared_body_len: usize,
    actual_body_len: usize,
    expected_header_present: bool,
) -> bool {
    declared_body_len == actual_body_len && expected_header_present
}

/// Chooses zero-copy borrow vs aligned copy for a retained IPC stream body slice.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Empty <==> body_empty,
        out is BorrowAligned <==> (!body_empty && align_offset == 0),
        out is CopyUnaligned <==> (!body_empty && align_offset != 0),
))]
pub fn stream_body_copy_action(body_empty: bool, align_offset: usize) -> StreamBodyAction {
    if body_empty {
        StreamBodyAction::Empty
    } else if align_offset == 0 {
        StreamBodyAction::BorrowAligned
    } else {
        StreamBodyAction::CopyUnaligned
    }
}

/// Whether `StreamSource::needs_copy` must allocate an owned aligned copy of a body slice.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (!bytes_empty && match source {
            StreamSourceKind::Borrowed => true,
            StreamSourceKind::Bytes => !align16_ok,
            StreamSourceKind::Buffer => dense_unions && !align4_ok,
        }),
))]
pub fn stream_source_needs_copy(
    source: StreamSourceKind,
    bytes_empty: bool,
    dense_unions: bool,
    align16_ok: bool,
    align4_ok: bool,
) -> bool {
    if bytes_empty {
        return false;
    }
    match source {
        StreamSourceKind::Borrowed => true,
        StreamSourceKind::Bytes => !align16_ok,
        StreamSourceKind::Buffer => dense_unions && !align4_ok,
    }
}

/// Required byte alignment for a stream body given whether the schema contains wide buffers.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == if has_wide_field { 16usize } else { 8usize },
        out == 8usize || out == 16usize,
))]
pub fn stream_alignment_for(has_wide_field: bool) -> usize {
    if has_wide_field { 16 } else { 8 }
}

/// Whether a ZSTD-compressed buffer's declared decoded length passes the expansion bound.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> !(is_zstd && decompresses && !may_decode),
))]
pub fn zstd_buffer_valid(is_zstd: bool, decompresses: bool, may_decode: bool) -> bool {
    !(is_zstd && decompresses && !may_decode)
}

/// Whether the final frame of a framed IPC stream is a valid 4-byte or 8-byte EOS marker.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (
            (len == 4 && b0 == 0 && b1 == 0 && b2 == 0 && b3 == 0)
            || (len == 8
                && b0 == 255 && b1 == 255 && b2 == 255 && b3 == 255
                && b4 == 0 && b5 == 0 && b6 == 0 && b7 == 0)
        ),
))]
#[allow(clippy::too_many_arguments)]
pub fn is_stream_end_marker(
    len: usize,
    b0: u8,
    b1: u8,
    b2: u8,
    b3: u8,
    b4: u8,
    b5: u8,
    b6: u8,
    b7: u8,
) -> bool {
    (len == 4 && b0 == 0 && b1 == 0 && b2 == 0 && b3 == 0)
        || (len == 8
            && b0 == 255 && b1 == 255 && b2 == 255 && b3 == 255
            && b4 == 0 && b5 == 0 && b6 == 0 && b7 == 0)
}

/// Whether a message header type is allowed inside a schema-less Arrow IPC stream.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (is_record_batch || is_dictionary_batch),
))]
pub fn schemaless_frame_allowed(is_record_batch: bool, is_dictionary_batch: bool) -> bool {
    is_record_batch || is_dictionary_batch
}

/// Whether legacy null-count normalization preserved every admitted batch layout invariant.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (
            same_version
            && same_header_type
            && same_body_len
            && same_dictionary
            && same_rows
            && same_compression
            && same_buffers
            && same_node_lengths
            && same_variadic_counts
        ),
))]
#[allow(clippy::too_many_arguments)]
pub fn normalized_layout_preserved(
    same_version: bool,
    same_header_type: bool,
    same_body_len: bool,
    same_dictionary: bool,
    same_rows: bool,
    same_compression: bool,
    same_buffers: bool,
    same_node_lengths: bool,
    same_variadic_counts: bool,
) -> bool {
    same_version
        && same_header_type
        && same_body_len
        && same_dictionary
        && same_rows
        && same_compression
        && same_buffers
        && same_node_lengths
        && same_variadic_counts
}

/// Flat Flight batches have one node per column and no variadic buffers.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> nodes == columns && variadic == 0,
))]
pub fn flat_shape_matches(nodes: usize, columns: usize, variadic: usize) -> bool {
    nodes == columns && variadic == 0
}

/// A field covers the entire batch. The sole unknown null count is -1.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> length == rows && -1 <= nulls && nulls <= rows,
))]
pub fn flat_field_matches(length: usize, rows: usize, nulls: i64) -> bool {
    length == rows && (nulls == -1 || (nulls >= 0 && nulls as u64 <= rows as u64))
}

/// A known zero null count ignores validity. An unknown count allows an absent bitmap,
/// but a present bitmap must then cover every row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> nulls == 0 || (nulls == -1 && bytes == 0) || bytes >= bitmap,
))]
pub fn flat_validity_fits(nulls: i64, bytes: usize, bitmap: usize) -> bool {
    if nulls == -1 && bytes == 0 { return true; }
    nulls == 0 || bytes >= bitmap
}

/// A Null column may omit its count or report exactly one null per row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> nulls == -1 || nulls == length,
))]
pub fn flat_nulls_match(nulls: i64, length: i64) -> bool {
    nulls == -1 || nulls == length
}
