//! Pure verified bounds, offset, and memory-reservation steps for `parquet/read.rs`.
//!
//! Covers chunk-reader bounds and slice capping, Parquet minimum file length and tail offset,
//! opening and footer memory-reservation bounds, row-group page end selection,
//! row-group decode allocation bounds, page index bounds, and non-empty row-group checks.
//!
//! `verification/verus/w12_fcfvi_steps` mounts this file and `rust/crates/format` verifies it in place.

#![allow(unexpected_cfgs)]
#![forbid(unsafe_code)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a slice reader has buffer space and unread bytes remaining before `length`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (buf_len > 0usize && position < length),
))]
pub fn slice_read_has_data(buf_len: usize, position: u64, length: u64) -> bool {
    buf_len > 0 && position < length
}

/// Clamps the read request length to the smaller of `buf_len` and `remaining` bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= buf_len,
        out <= remaining,
        out == buf_len || out == remaining,
))]
pub fn slice_read_cap(buf_len: usize, remaining: usize) -> usize {
    if buf_len < remaining {
        buf_len
    } else {
        remaining
    }
}

/// Whether a chunk-reader seek start lies at or before the file's end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (start <= file_length),
))]
pub fn seek_start_valid(start: u64, file_length: u64) -> bool {
    start <= file_length
}

/// Computes the checked end offset `start + length` and ensures it does not exceed `file_length`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(end) ==> end as int == start as int + length as int && end <= file_length,
        out is None ==> (start as int + length as int > u64::MAX as int)
            || (start as int + length as int > file_length as int),
))]
pub fn byte_range_end(start: u64, length: u64, file_length: u64) -> Option<u64> {
    let end = match start.checked_add(length) {
        Some(v) => v,
        None => return None,
    };
    if end <= file_length {
        Some(end)
    } else {
        None
    }
}

/// Whether a file meets the 12-byte minimum Parquet size (`PAR1` header + 4-byte footer len + `PAR1`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (file_length >= 12u64),
))]
pub fn file_meets_min_parquet_len(file_length: u64) -> bool {
    file_length >= 12
}

/// Computes the 8-byte Parquet tail start offset `file_length - 8` when `file_length >= 12`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(off) ==> file_length >= 12u64 && off as int == file_length as int - 8,
        out is None ==> file_length < 12u64,
))]
pub fn tail_offset(file_length: u64) -> Option<u64> {
    if file_length >= 12 {
        Some(file_length - 8)
    } else {
        None
    }
}

/// Computes the conservative opening allocation bound `(meta_bytes + schema_bytes) * 2 + 16_384`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(bound) ==> bound as int == (meta_bytes as int + schema_bytes as int) * 2 + 16_384,
        out is None ==> (meta_bytes as int + schema_bytes as int > usize::MAX as int)
            || ((meta_bytes as int + schema_bytes as int) * 2 > usize::MAX as int)
            || ((meta_bytes as int + schema_bytes as int) * 2 + 16_384 > usize::MAX as int),
))]
pub fn opening_allocation_bound_bytes(meta_bytes: usize, schema_bytes: usize) -> Option<usize> {
    let base = match meta_bytes.checked_add(schema_bytes) {
        Some(v) => v,
        None => return None,
    };
    let doubled = match base.checked_mul(2) {
        Some(v) => v,
        None => return None,
    };
    doubled.checked_add(16_384)
}

/// Computes the checked footer reservation charge `footer_len + 4096`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(charge) ==> charge as int == footer_len as int + 4096,
        out is None ==> footer_len as int + 4096 > usize::MAX as int,
))]
pub fn footer_charge_bytes(footer_len: usize) -> Option<usize> {
    footer_len.checked_add(4096)
}

/// Selects a row-group page's end offset: the next row group's start if present, else `rg_end`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        next_start matches Some(s) ==> out == s,
        next_start is None ==> out == rg_end,
))]
pub fn page_end_offset(rg_end: u64, next_start: Option<u64>) -> u64 {
    match next_start {
        Some(s) => s,
        None => rg_end,
    }
}

/// Computes the checked row-group decode allocation bound `uncompressed * 3 + compressed + num_rows * 48 + 65_536`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(bound) ==> bound as int
            == uncompressed as int * 3 + compressed as int + num_rows as int * 48 + 65_536,
        out is None ==> (num_rows as int * 48 > usize::MAX as int)
            || (uncompressed as int * 3 > usize::MAX as int)
            || (uncompressed as int * 3 + compressed as int > usize::MAX as int)
            || (uncompressed as int * 3 + compressed as int + num_rows as int * 48 > usize::MAX as int)
            || (uncompressed as int * 3 + compressed as int + num_rows as int * 48 + 65_536 > usize::MAX as int),
))]
pub fn row_group_decode_bound_bytes(
    uncompressed: usize,
    compressed: usize,
    num_rows: usize,
) -> Option<usize> {
    let rows_overhead = match num_rows.checked_mul(48) {
        Some(v) => v,
        None => return None,
    };
    let decoded = match uncompressed.checked_mul(3) {
        Some(v) => v,
        None => return None,
    };
    let with_comp = match decoded.checked_add(compressed) {
        Some(v) => v,
        None => return None,
    };
    let with_rows = match with_comp.checked_add(rows_overhead) {
        Some(v) => v,
        None => return None,
    };
    with_rows.checked_add(65_536)
}

/// Whether a requested row-group page index lies below `page_count`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (page < page_count),
))]
pub fn page_index_in_bounds(page: usize, page_count: usize) -> bool {
    page < page_count
}

/// Whether a Parquet row group holds at least one row to decode.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (num_rows > 0usize),
))]
pub fn row_group_has_rows(num_rows: usize) -> bool {
    num_rows > 0
}
