//! Pure verified decision and accounting steps for `timeseries.rs`.
//!
//! Covers retraction delta/bitmap bounds, exact roaring consumption, emptiness
//! predicates, column index bounds, compression gating, zone-map upper bounds,
//! column-signature arity, payload byte accumulation, and decompression dispatch.
//!
//! `verification/verus/w9_ffcb_steps` mounts this file and `rust/crates/format` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether the number of versioned retraction deltas stays within the wire limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (delta_count <= max_deltas),
))]
pub fn retraction_delta_count_fits(delta_count: u64, max_deltas: u64) -> bool {
    delta_count <= max_deltas
}

/// Whether a serialized roaring bitmap stays within the maximum permitted wire size.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (size <= max_bytes),
))]
pub fn roaring_bitmap_size_fits(size: u64, max_bytes: u64) -> bool {
    size <= max_bytes
}

/// Whether roaring deserialization consumed every byte of its framed payload.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (cursor_pos == byte_len),
))]
pub fn roaring_consumed_exact(cursor_pos: u64, byte_len: u64) -> bool {
    cursor_pos == byte_len
}

/// Whether a block's versioned retraction state has neither base retractions nor deltas.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (base_empty && deltas_empty),
))]
pub fn retractions_empty(base_empty: bool, deltas_empty: bool) -> bool {
    base_empty && deltas_empty
}

/// Whether encoding `VersionedRetractions` must serialize a non-empty base bitmap.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !base_empty,
))]
pub fn retraction_base_needs_bitmap(base_empty: bool) -> bool {
    !base_empty
}

/// Whether a decoded retraction delta bitmap is non-empty as required by the wire format.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !bitmap_empty,
))]
pub fn delta_bitmap_nonempty(bitmap_empty: bool) -> bool {
    !bitmap_empty
}

/// Whether a row index lies strictly below a bit-packed `Bool` column's length.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (index < len),
))]
pub fn bool_index_in_bounds(index: usize, len: usize) -> bool {
    index < len
}

/// Whether a column's raw payload is eligible for zstd framing (`Float64` uses ALP directly).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !is_float64,
))]
pub fn should_compress_column(is_float64: bool) -> bool {
    !is_float64
}

/// Exclusive upper bound `last + 1` (saturating at `i64::MAX`) for an instant-series zone map.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        last < i64::MAX ==> out as int == last as int + 1,
        last == i64::MAX ==> out == i64::MAX,
))]
pub fn zone_map_upper_bound(last: i64) -> i64 {
    if last < i64::MAX {
        last + 1
    } else {
        i64::MAX
    }
}

/// Whether a block's decoded column list has the exact arity expected by a caller.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (held == expected),
))]
pub fn columns_count_match(held: usize, expected: usize) -> bool {
    held == expected
}

/// Saturating accumulation of declared uncompressed payload bytes across columns.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (total as int + added as int <= u64::MAX as int)
            ==> out as int == total as int + added as int,
        (total as int + added as int > u64::MAX as int)
            ==> out == u64::MAX,
))]
pub fn payload_bytes_step(total: u64, added: u64) -> u64 {
    if added <= u64::MAX - total {
        total + added
    } else {
        u64::MAX
    }
}

/// How a stored `ColumnExtent` reads its uncompressed payload bytes.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ColumnPayloadMode {
    BorrowRaw,
    DecompressZstd,
}

/// Routes a stored column extent to zero-copy borrowing or bounded zstd decompression.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is BorrowRaw <==> !packed,
        out is DecompressZstd <==> packed,
))]
pub fn column_payload_mode(packed: bool) -> ColumnPayloadMode {
    if packed {
        ColumnPayloadMode::DecompressZstd
    } else {
        ColumnPayloadMode::BorrowRaw
    }
}

/// Saturating addition of `base + extra` bytes for block memory estimation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (base as int + extra as int <= usize::MAX as int)
            ==> out as int == base as int + extra as int,
        (base as int + extra as int > usize::MAX as int)
            ==> out == usize::MAX,
))]
pub fn block_memory_add(base: usize, extra: usize) -> usize {
    if extra <= usize::MAX - base {
        base + extra
    } else {
        usize::MAX
    }
}
