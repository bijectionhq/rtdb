//! Pure spill framing, IPC scratch bounds, record-header validation, and fragment reassembly
//! state machines carved from `query-operators::spill`.
//!
//! `verification/verus/w9_cilq_steps` mounts this file and `rust/crates/query-operators` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Classification of a 1-byte spill column-page marker frame.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SpillPageMarker {
    Empty,
    ArrowRecord,
    Fragments,
    Invalid,
}

/// Initial dispatch decision for `reassemble_fragments`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ReassembleStart {
    EmptySources,
    ShortWidth,
    SingleSource,
    MultiSource,
}

/// Number of frame-end manifest entries reserved for one write (marker + payload, or payload alone).
#[cfg_attr(verus_keep_ghost, verus_spec(slots =>
    ensures
        has_marker ==> slots == 2usize,
        !has_marker ==> slots == 1usize,
))]
pub fn frame_slots_needed(has_marker: bool) -> usize {
    if has_marker { 2 } else { 1 }
}

/// Computes the plaintext payload length `8 + metadata_len + body_len` of a spanned join record without overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> total as int == 8 + metadata_len as int + body_len as int,
        out is None ==> 8 + metadata_len as int + body_len as int > u64::MAX as int,
))]
pub fn spanned_join_frame_len(metadata_len: usize, body_len: usize) -> Option<u64> {
    let with_meta = match 8u64.checked_add(metadata_len as u64) {
        Some(v) => v,
        None => return None,
    };
    with_meta.checked_add(body_len as u64)
}

/// Computes `array_bytes * 6 + schema_bytes` for encoded join-record scratch reservation without overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> total as int == array_bytes as int * 6 + schema_bytes as int,
        out is None ==> array_bytes as int * 6 + schema_bytes as int > usize::MAX as int,
))]
pub fn join_encode_scratch_bound(array_bytes: usize, schema_bytes: usize) -> Option<usize> {
    let body = match array_bytes.checked_mul(6) {
        Some(v) => v,
        None => return None,
    };
    body.checked_add(schema_bytes)
}

/// Computes `array_bytes * 6 + schema_bytes * 8 + 8192` for Arrow spill scratch reservation without overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> total as int == array_bytes as int * 6 + schema_bytes as int * 8 + 8192,
        out is None ==> array_bytes as int * 6 + schema_bytes as int * 8 + 8192 > usize::MAX as int,
))]
pub fn arrow_spill_scratch_bound(array_bytes: usize, schema_bytes: usize) -> Option<usize> {
    let body = match array_bytes.checked_mul(6) {
        Some(v) => v,
        None => return None,
    };
    let schema = match schema_bytes.checked_mul(8) {
        Some(v) => v,
        None => return None,
    };
    let sum = match body.checked_add(schema) {
        Some(v) => v,
        None => return None,
    };
    sum.checked_add(8192)
}

/// Computes `length * expansion + 4096` for decoded spill-frame reservation without overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> total as int == length as int * expansion as int + 4096,
        out is None ==> length as int * expansion as int + 4096 > usize::MAX as int,
))]
pub fn frame_read_reservation_bound(length: usize, expansion: usize) -> Option<usize> {
    let scaled = match length.checked_mul(expansion) {
        Some(v) => v,
        None => return None,
    };
    scaled.checked_add(4096)
}

/// Whether a decoded Arrow IPC spill frame contains exactly one admissible batch with no trailing bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == ((allow_empty || num_rows > 0) && !has_more_batches && !trailing_nonempty),
))]
pub fn arrow_frame_admissible(
    allow_empty: bool,
    num_rows: usize,
    has_more_batches: bool,
    trailing_nonempty: bool,
) -> bool {
    (allow_empty || num_rows > 0) && !has_more_batches && !trailing_nonempty
}

/// Whether a column-page marker frame has the required 1-byte length.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (length == 1),
))]
pub fn marker_frame_length_valid(length: usize) -> bool {
    length == 1
}

/// Classifies a column-page marker byte slice by its length and first byte.
#[cfg_attr(verus_keep_ghost, verus_spec(kind =>
    ensures
        (len == 1 && first_byte == 0) ==> (kind is Empty),
        (len == 1 && first_byte == 1) ==> (kind is ArrowRecord),
        (len == 1 && first_byte == 2) ==> (kind is Fragments),
        (len != 1 || first_byte > 2) ==> (kind is Invalid),
))]
pub fn classify_page_marker(len: usize, first_byte: u8) -> SpillPageMarker {
    if len != 1 {
        SpillPageMarker::Invalid
    } else if first_byte == 0 {
        SpillPageMarker::Empty
    } else if first_byte == 1 {
        SpillPageMarker::ArrowRecord
    } else if first_byte == 2 {
        SpillPageMarker::Fragments
    } else {
        SpillPageMarker::Invalid
    }
}

/// Validates and computes the body offset `header_size + 8` inside a `frame_len`-byte Arrow record frame.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (header_size as int + 8 <= frame_len as int) ==> (out matches Some(offset) && offset as int == header_size as int + 8),
        (header_size as int + 8 > frame_len as int) ==> (out is None),
))]
pub fn record_header_offset(header_size: usize, frame_len: usize) -> Option<usize> {
    let offset = match header_size.checked_add(8) {
        Some(v) => v,
        None => return None,
    };
    if offset <= frame_len {
        Some(offset)
    } else {
        None
    }
}

/// Whether an Arrow IPC record frame's declared body length matches `actual_len` and carries no compression.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (!has_compression && declared_len >= 0 && declared_len as u64 == actual_len as u64),
))]
pub fn record_body_valid(declared_len: i64, actual_len: usize, has_compression: bool) -> bool {
    !has_compression && declared_len >= 0 && (declared_len as u64) == (actual_len as u64)
}

/// Computes the extra schema reservation `512 + retained_metadata` once `funded_retained + 512 + retained_metadata`
/// fits within `usize::MAX`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(extra) ==> (
            funded_retained as int + 512 + retained_metadata as int <= usize::MAX as int
            && extra as int == 512 + retained_metadata as int
        ),
        out is None ==> funded_retained as int + 512 + retained_metadata as int > usize::MAX as int,
))]
pub fn record_retained_extra(funded_retained: usize, retained_metadata: usize) -> Option<usize> {
    let with_fixed = match funded_retained.checked_add(512) {
        Some(v) => v,
        None => return None,
    };
    let total = match with_fixed.checked_add(retained_metadata) {
        Some(v) => v,
        None => return None,
    };
    Some(total - funded_retained)
}

/// Whether an Arrow null column represents an absent fragment vector rather than a typed `Nothing` column.
#[cfg_attr(verus_keep_ghost, verus_spec(absent =>
    ensures
        absent == (is_null_type && nullable && !is_nothing_logical),
))]
pub fn fragment_arrow_absent(
    is_null_type: bool,
    nullable: bool,
    is_nothing_logical: bool,
) -> bool {
    is_null_type && nullable && !is_nothing_logical
}

/// Initial dispatch decision for `reassemble_fragments` from source count and minimum-width check.
#[cfg_attr(verus_keep_ghost, verus_spec(decision =>
    ensures
        num_sources == 0 ==> (decision is EmptySources),
        (num_sources > 0 && any_short_width) ==> (decision is ShortWidth),
        (num_sources == 1 && !any_short_width) ==> (decision is SingleSource),
        (num_sources > 1 && !any_short_width) ==> (decision is MultiSource),
))]
pub fn reassemble_start_action(num_sources: usize, any_short_width: bool) -> ReassembleStart {
    if num_sources == 0 {
        ReassembleStart::EmptySources
    } else if any_short_width {
        ReassembleStart::ShortWidth
    } else if num_sources == 1 {
        ReassembleStart::SingleSource
    } else {
        ReassembleStart::MultiSource
    }
}
