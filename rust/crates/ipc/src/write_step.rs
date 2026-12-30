//! Pure write decisions and framing arithmetic for IPC writers and fragments.
//!
//! Covers output byte-limit enforcement, empty-sink verification, buffer/block/scratch
//! and footer reservation arithmetic, canonical vs. standard stream writer selection,
//! 64-byte alignment padding, uncompressed span accounting, and first-schema frame
//! accumulation state transitions.
//!
//! `verification/verus/w9_ffcb_steps` mounts this file and `rust/crates/ipc` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A paid append accepts the entire slice or returns its refusal unchanged.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ok <==> appended is Ok,
        out matches Ok(count) ==> count as int == bytes@.len(),
        appended matches Err(reason) ==> out == Err(reason),
))]
pub(crate) fn fragment_write_result<E>(appended: Result<(), E>, bytes: &[u8]) -> Result<usize, E> {
    match appended {
        Ok(()) => Ok(bytes.len()),
        Err(reason) => Err(reason),
    }
}

/// Whether appending `len` bytes at `position` stays within `limit` without overflowing `u64`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (position as int + len as int <= limit as int),
))]
pub fn limited_write_fits(position: u64, len: u64, limit: u64) -> bool {
    match position.checked_add(len) {
        Some(next) => next <= limit,
        None => false,
    }
}

/// Whether the byte count reported by an underlying writer does not exceed the offered buffer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (count <= buf_len),
))]
pub fn limited_written_count_valid(count: usize, buf_len: usize) -> bool {
    count <= buf_len
}

/// Whether lowering a file writer's byte limit still admits all bytes already written.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (position <= byte_limit),
))]
pub fn byte_limit_admits_position(position: u64, byte_limit: u64) -> bool {
    position <= byte_limit
}

/// Whether a seekable output sink is empty and positioned at byte offset zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (stream_pos == 0u64 && end_pos == 0u64),
))]
pub fn stream_is_empty(stream_pos: u64, end_pos: u64) -> bool {
    stream_pos == 0 && end_pos == 0
}

/// Resolves the `BufWriter` capacity from an optional buffer reservation size.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        buffered_bytes matches Some(n) ==> out == n,
        buffered_bytes is None ==> out == 0usize,
))]
pub fn sink_buffer_capacity(buffered_bytes: Option<usize>) -> usize {
    match buffered_bytes {
        Some(n) => n,
        None => 0,
    }
}

/// Per-block footer metadata bound `(dict_count + 1) * 512` without overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> total as int == (dict_count as int + 1) * 512,
        out is None ==> (dict_count as int + 1) * 512 > usize::MAX as int,
))]
pub fn block_bound_bytes(dict_count: usize) -> Option<usize> {
    let entries = match dict_count.checked_add(1) {
        Some(v) => v,
        None => return None,
    };
    entries.checked_mul(512)
}

/// Per-page encoding scratch bound `schema_bytes + array_bytes * 4` without overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> total as int == schema_bytes as int + array_bytes as int * 4,
        out is None ==> schema_bytes as int + array_bytes as int * 4 > usize::MAX as int,
))]
pub fn page_scratch_bytes(schema_bytes: usize, array_bytes: usize) -> Option<usize> {
    let scaled = match array_bytes.checked_mul(4) {
        Some(v) => v,
        None => return None,
    };
    schema_bytes.checked_add(scaled)
}

/// Final footer reservation bound `schema_bytes + block_count * block_bound` without overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total)
            ==> total as int == schema_bytes as int + block_count as int * block_bound as int,
        out is None
            ==> schema_bytes as int + block_count as int * block_bound as int > usize::MAX as int,
))]
pub fn footer_reserve_bytes(
    schema_bytes: usize,
    block_count: usize,
    block_bound: usize,
) -> Option<usize> {
    let blocks = match block_count.checked_mul(block_bound) {
        Some(v) => v,
        None => return None,
    };
    schema_bytes.checked_add(blocks)
}

/// Dispatch between RTDB's canonical IPC stream encoder and the standard Arrow stream writer.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StreamWriterMode {
    Canonical,
    Standard,
}

/// Routes a stream schema to the canonical or standard Arrow IPC writer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Canonical <==> canonical_supported,
        out is Standard <==> !canonical_supported,
))]
pub fn stream_writer_mode(canonical_supported: bool) -> StreamWriterMode {
    if canonical_supported {
        StreamWriterMode::Canonical
    } else {
        StreamWriterMode::Standard
    }
}

/// Zero-padding byte count required to reach the next 64-byte Arrow IPC buffer boundary.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out < 64usize,
        (length as int + out as int) % 64 == 0,
        (length % 64usize == 0usize) <==> (out == 0usize),
))]
pub fn alignment_padding_64(length: usize) -> usize {
    let rem = length % 64;
    if rem == 0 {
        0
    } else {
        64 - rem
    }
}

/// Subtracts one span's byte length from the remaining declared uncompressed buffer length.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(rem) ==> (chunk_len <= remaining && rem as int == remaining as int - chunk_len as int),
        out is None ==> chunk_len > remaining,
))]
pub fn uncompressed_span_remaining(remaining: usize, chunk_len: usize) -> Option<usize> {
    remaining.checked_sub(chunk_len)
}

/// Whether an uncompressed buffer's spans matched its exact declared byte length.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (remaining == 0usize),
))]
pub fn uncompressed_spans_complete(remaining: usize) -> bool {
    remaining == 0
}

/// Target buffered byte count for `FirstSchemaWriter`: 8-byte header prefix before metadata length is known.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        expected matches Some(n) ==> out == n,
        expected is None ==> out == 8usize,
))]
pub fn schema_frame_target(expected: Option<usize>) -> usize {
    match expected {
        Some(n) => n,
        None => 8,
    }
}

/// Number of incoming bytes to copy into the schema prefix buffer without exceeding `target`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires pending_len <= target,
    ensures
        out <= input_len,
        pending_len + out <= target,
        out == input_len || pending_len + out == target,
))]
pub fn schema_frame_take(target: usize, pending_len: usize, input_len: usize) -> usize {
    let need = target - pending_len;
    if need < input_len {
        need
    } else {
        input_len
    }
}

/// Next transition for `FirstSchemaWriter` after appending bytes to `pending`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SchemaFrameProgress {
    NeedMore,
    ParseHeader,
    Ready,
}

/// Determines whether `FirstSchemaWriter` needs more bytes, can read the 8-byte header, or can patch and flush.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is NeedMore <==> (pending_len != target),
        out is ParseHeader <==> (pending_len == target && expected is None),
        out is Ready <==> (pending_len == target && expected is Some),
))]
pub fn schema_frame_progress(
    pending_len: usize,
    target: usize,
    expected: Option<usize>,
) -> SchemaFrameProgress {
    if pending_len != target {
        SchemaFrameProgress::NeedMore
    } else if expected.is_none() {
        SchemaFrameProgress::ParseHeader
    } else {
        SchemaFrameProgress::Ready
    }
}
