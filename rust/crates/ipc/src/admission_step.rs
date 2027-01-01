//! Pure verified state-decision and memory-bound steps for `ipc/admission.rs`.
//!
//! Covers file/footer inspection bounds, block header/type/length validation,
//! message body length bounds, bufferless null-batch fast-path gating,
//! IPC stream termination checks, codec workspace sizing, and checked
//! schema/metadata allocation arithmetic.
//!
//! `verification/verus/w10_ffcv_steps` mounts this file and `rust/crates/format` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Footer inspection scratch reservation `footer_length * 2 + 65_536` without overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> total as int == footer_length as int * 2 + 65_536,
        out is None ==> footer_length as int * 2 + 65_536 > usize::MAX as int,
))]
pub fn footer_reserve_bound(footer_length: usize) -> Option<usize> {
    let doubled = match footer_length.checked_mul(2) {
        Some(v) => v,
        None => return None,
    };
    doubled.checked_add(65_536)
}

/// File allocation footer bound `place_len * 64 + 65_536` without overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> total as int == place_len as int * 64 + 65_536,
        out is None ==> place_len as int * 64 + 65_536 > usize::MAX as int,
))]
pub fn file_footer_bound(place_len: usize) -> Option<usize> {
    let scaled = match place_len.checked_mul(64) {
        Some(v) => v,
        None => return None,
    };
    scaled.checked_add(65_536)
}

/// Encoded footer bytes including the 10-byte Arrow file tail (`footer_length + 10`, saturating).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (footer_length as int + 10 <= usize::MAX as int)
            ==> out as int == footer_length as int + 10,
        (footer_length as int + 10 > usize::MAX as int)
            ==> out == usize::MAX,
))]
pub fn footer_encoded_bytes(footer_length: usize) -> usize {
    if footer_length <= usize::MAX - 10 {
        footer_length + 10
    } else {
        usize::MAX
    }
}

/// Whether a block's parsed header end stays within its declared metadata length.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (header_end <= metadata_length),
))]
pub fn block_header_fits(header_end: usize, metadata_length: usize) -> bool {
    header_end <= metadata_length
}

/// Whether a block's message header kind matches its footer inventory classification.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (expected_dict == actual_dict),
))]
pub fn block_kind_matches(expected_dict: bool, actual_dict: bool) -> bool {
    expected_dict == actual_dict
}

/// Whether a block's message body length agrees exactly with its footer extent body length.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (message_body_len == extent_body_len),
))]
pub fn block_body_length_matches(message_body_len: usize, extent_body_len: usize) -> bool {
    message_body_len == extent_body_len
}

/// How a message disagrees with the footer block that holds it.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy)]
pub enum BlockMismatch {
    Header,
    Kind,
    BodyLength,
}

/// The first disagreement of a block's message with its footer: a header past the metadata, another kind, then another body length.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(BlockMismatch::Header) <==> header_end > metadata_length,
        out matches Some(BlockMismatch::Kind) <==> header_end <= metadata_length && expected_dict != actual_dict,
        out matches Some(BlockMismatch::BodyLength) <==> header_end <= metadata_length && expected_dict == actual_dict
            && message_body_len != extent_body_len,
        out is None <==> header_end <= metadata_length && expected_dict == actual_dict && message_body_len == extent_body_len,
))]
pub fn block_mismatch(
    header_end: usize,
    metadata_length: usize,
    expected_dict: bool,
    actual_dict: bool,
    message_body_len: usize,
    extent_body_len: usize,
) -> Option<BlockMismatch> {
    if !block_header_fits(header_end, metadata_length) {
        Some(BlockMismatch::Header)
    } else if !block_kind_matches(expected_dict, actual_dict) {
        Some(BlockMismatch::Kind)
    } else if !block_body_length_matches(message_body_len, extent_body_len) {
        Some(BlockMismatch::BodyLength)
    } else {
        None
    }
}

/// Whether a message's declared body length fits inside the available body slice.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (declared_body_len <= body_length),
))]
pub fn message_body_fits(declared_body_len: usize, body_length: usize) -> bool {
    declared_body_len <= body_length
}

/// Whether a record batch qualifies for the all-Null bufferless descriptor bound fast path.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_record_batch && body_empty && uncompressed && buffers_empty && nodes_match_fields),
))]
pub fn null_batch_fast_path(
    is_record_batch: bool,
    body_empty: bool,
    uncompressed: bool,
    buffers_empty: bool,
    nodes_match_fields: bool,
) -> bool {
    is_record_batch && body_empty && uncompressed && buffers_empty && nodes_match_fields
}

/// Whether an IPC stream end marker at `position` is valid for a `terminated` stream of `bytes_len`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!terminated || position == bytes_len),
))]
pub fn stream_end_marker_valid(terminated: bool, position: usize, bytes_len: usize) -> bool {
    !terminated || position == bytes_len
}

/// What follows the last frame of a stream.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy)]
pub enum StreamEnd {
    Whole,
    /// Bytes stand behind the end marker.
    Trailing,
    /// The bytes ended without the marker that the caller requires.
    Unmarked,
}

/// Judges the end of a stream, where `marked` says that an end marker and not the last byte ended it at `position`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Trailing <==> terminated && marked && position != bytes_len,
        out is Unmarked <==> terminated && !marked,
        out is Whole <==> !terminated || (marked && position == bytes_len),
))]
pub fn stream_end(marked: bool, terminated: bool, position: usize, bytes_len: usize) -> StreamEnd {
    if marked {
        if stream_end_marker_valid(terminated, position, bytes_len) { StreamEnd::Whole } else { StreamEnd::Trailing }
    } else if stream_eof_valid(terminated) {
        StreamEnd::Whole
    } else {
        StreamEnd::Unmarked
    }
}

/// Whether reaching EOF without seeing an explicit end marker is valid for `terminated`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !terminated,
))]
pub fn stream_eof_valid(terminated: bool) -> bool {
    !terminated
}

/// Compression workspace byte bound by codec tag (`0` = LZ4_FRAME 64 MiB, `1` = ZSTD 1 MiB, other = unknown).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        codec_tag == 0u8 ==> out == Some(67_108_864usize),
        codec_tag == 1u8 ==> out == Some(1_048_576usize),
        (codec_tag != 0u8 && codec_tag != 1u8) ==> out is None,
))]
pub fn codec_workspace_for_kind(codec_tag: u8) -> Option<usize> {
    if codec_tag == 0 {
        Some(67_108_864)
    } else if codec_tag == 1 {
        Some(1_048_576)
    } else {
        None
    }
}

/// Checked addition for allocation bounds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(v) ==> v as int == left as int + right as int,
        out is None ==> left as int + right as int > usize::MAX as int,
))]
pub fn checked_allocation_add(left: usize, right: usize) -> Option<usize> {
    left.checked_add(right)
}

/// Checked multiplication for allocation bounds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(v) ==> v as int == left as int * right as int,
        out is None ==> left as int * right as int > usize::MAX as int,
))]
pub fn checked_allocation_mul(left: usize, right: usize) -> Option<usize> {
    left.checked_mul(right)
}

/// Stream custom-metadata entry reservation `512 + (key_len + value_len) * 8` without overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> total as int == 512 + (key_len as int + value_len as int) * 8,
        out is None ==> 512 + (key_len as int + value_len as int) * 8 > usize::MAX as int,
))]
pub fn stream_metadata_entry_bytes(key_len: usize, value_len: usize) -> Option<usize> {
    let len = match key_len.checked_add(value_len) {
        Some(v) => v,
        None => return None,
    };
    let scaled = match len.checked_mul(8) {
        Some(v) => v,
        None => return None,
    };
    scaled.checked_add(512)
}

/// Stream schema field base reservation `2048 + union_ids * 16 + (name_len + tz_len) * 8` without overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total)
            ==> total as int == 2048 + union_ids as int * 16 + (name_len as int + tz_len as int) * 8,
        out is None
            ==> 2048 + union_ids as int * 16 + (name_len as int + tz_len as int) * 8 > usize::MAX as int,
))]
pub fn schema_field_base_bytes(
    name_len: usize,
    tz_len: usize,
    union_ids: usize,
) -> Option<usize> {
    let text = match name_len.checked_add(tz_len) {
        Some(v) => v,
        None => return None,
    };
    let strings = match text.checked_mul(8) {
        Some(v) => v,
        None => return None,
    };
    let unions = match union_ids.checked_mul(16) {
        Some(v) => v,
        None => return None,
    };
    let body = match unions.checked_add(strings) {
        Some(v) => v,
        None => return None,
    };
    body.checked_add(2048)
}
