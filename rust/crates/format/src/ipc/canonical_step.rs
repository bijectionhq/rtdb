//! Pure verified framing, offset, alignment, and metadata-ordering steps for `ipc/canonical.rs`.
//!
//! Covers file position advancement, padded record-batch bounds, 8-byte alignment padding,
//! metadata key sort grouping and reserved-key filtering, Arrow time bit widths,
//! child-count validation, fixed-width and offset-buffer slicing bounds, and unsliced
//! run-end fast-path recognition.
//!
//! `verification/verus/w11_fccfv_steps` mounts this file and `rust/crates/format` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// File byte offset after writing the 8-byte Arrow file magic header and initial framed schema message.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(pos) ==> pos as int == 8 + framed_len as int,
        out is None ==> 8 + framed_len as int > u64::MAX as int,
))]
pub fn initial_file_position(framed_len: u64) -> Option<u64> {
    8u64.checked_add(framed_len)
}

/// Checked file offset advancement after appending one `(metadata_len, body_len)` record batch block.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(next) ==> next as int == position as int + metadata_len as int + body_len as int,
        out is None ==> position as int + metadata_len as int + body_len as int > u64::MAX as int,
))]
pub fn next_file_position(position: u64, metadata_len: u64, body_len: u64) -> Option<u64> {
    let block_bytes = match metadata_len.checked_add(body_len) {
        Some(v) => v,
        None => return None,
    };
    position.checked_add(block_bytes)
}

/// Whether an encoded batch body fits within the target padded block body length.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (actual_body <= max_body),
))]
pub fn padded_body_fits(actual_body: i64, max_body: i64) -> bool {
    actual_body <= max_body
}

/// Checked capacity `metadata_end + body_end` for an encoded padded record batch block.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(cap) ==> cap as int == metadata_end as int + body_end as int,
        out is None ==> metadata_end as int + body_end as int > usize::MAX as int,
))]
pub fn padded_block_capacity(metadata_end: usize, body_end: usize) -> Option<usize> {
    metadata_end.checked_add(body_end)
}

/// Checked total framed message byte count `prefix_len + metadata_len + padding`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> total as int == prefix_len as int + metadata_len as int + padding as int,
        out is None ==> prefix_len as int + metadata_len as int + padding as int > usize::MAX as int,
))]
pub fn framed_total_bytes(prefix_len: usize, metadata_len: usize, padding: usize) -> Option<usize> {
    let head = match prefix_len.checked_add(metadata_len) {
        Some(v) => v,
        None => return None,
    };
    head.checked_add(padding)
}

/// Canonical metadata key sort group: `0` for extension name, `1` for extension metadata, `2` otherwise.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        is_ext_name ==> out == 0u8,
        !is_ext_name && is_ext_meta ==> out == 1u8,
        !is_ext_name && !is_ext_meta ==> out == 2u8,
))]
pub fn metadata_key_group(is_ext_name: bool, is_ext_meta: bool) -> u8 {
    if is_ext_name {
        0
    } else if is_ext_meta {
        1
    } else {
        2
    }
}

/// Whether a custom metadata entry is emitted (omits internal decimal keys on fields).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(is_field && is_reserved),
))]
pub fn include_metadata_entry(is_field: bool, is_reserved: bool) -> bool {
    !(is_field && is_reserved)
}

/// Arrow IPC Time bit width: `32` for Second/Millisecond, `64` for Microsecond/Nanosecond.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        is_second_or_milli ==> out == 32i32,
        !is_second_or_milli ==> out == 64i32,
))]
pub fn time_bit_width(is_second_or_milli: bool) -> i32 {
    if is_second_or_milli {
        32
    } else {
        64
    }
}

/// Zero-padding bytes required to advance `written` to the next 8-byte Arrow IPC boundary.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out < 8usize,
        (written as int + out as int) % 8 == 0,
        (written % 8 == 0) ==> out == 0usize,
))]
pub fn align8_padding(written: usize) -> usize {
    let rem = written % 8;
    if rem == 0 {
        0
    } else {
        8 - rem
    }
}

/// Whether a compound Arrow array's child count matches its field schema's children.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (fields_len == children_len),
))]
pub fn child_count_matches(fields_len: usize, children_len: usize) -> bool {
    fields_len == children_len
}

/// Whether a fixed-width value buffer requires slicing (`offset != 0` or `wanted < buf_len`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (offset != 0usize || wanted < buf_len),
))]
pub fn fixed_width_needs_slice(offset: usize, wanted: usize, buf_len: usize) -> bool {
    offset != 0 || wanted < buf_len
}

/// Computes the checked `(start, slice_len)` window for a sliced fixed-width value buffer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some((start, len)) ==> {
            &&& start as int == offset as int * byte_width as int
            &&& start <= buf_len
            &&& start as int + len as int <= buf_len as int
            &&& len <= wanted
        },
        out is None ==> (offset as int * byte_width as int > usize::MAX as int)
            || (offset as int * byte_width as int > buf_len as int),
))]
pub fn fixed_width_slice_bounds(
    offset: usize,
    wanted: usize,
    byte_width: usize,
    buf_len: usize,
) -> Option<(usize, usize)> {
    let start = match offset.checked_mul(byte_width) {
        Some(v) => v,
        None => return None,
    };
    if start > buf_len {
        return None;
    }
    let avail = buf_len - start;
    let len = if wanted < avail { wanted } else { avail };
    Some((start, len))
}

/// Computes the checked `(byte_offset, byte_len)` slice for a zero-based Arrow offset buffer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some((byte_offset, byte_len)) ==> {
            &&& byte_offset as int == offset as int * width as int
            &&& byte_len as int == (rows as int + 1) * width as int
        },
        out is None ==> (offset as int * width as int > usize::MAX as int)
            || (rows as int + 1 > usize::MAX as int)
            || ((rows as int + 1) * width as int > usize::MAX as int),
))]
pub fn rebase_zero_slice_bounds(offset: usize, rows: usize, width: usize) -> Option<(usize, usize)> {
    let byte_offset = match offset.checked_mul(width) {
        Some(v) => v,
        None => return None,
    };
    let count = match rows.checked_add(1) {
        Some(v) => v,
        None => return None,
    };
    let byte_len = match count.checked_mul(width) {
        Some(v) => v,
        None => return None,
    };
    Some((byte_offset, byte_len))
}

/// Whether a non-empty run-end column is already unsliced (`offset == 0` and last run end equals `len`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (offset == 0usize && match max_value {
            Some(m) => m == len,
            None => false,
        }),
))]
pub fn run_end_is_unsliced(offset: usize, max_value: Option<usize>, len: usize) -> bool {
    if offset != 0 {
        return false;
    }
    match max_value {
        Some(m) => m == len,
        None => false,
    }
}
