//! Pure structural, arithmetic and header-validation steps for framed and single-record sealing.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const FIXED_HEADER_BYTES: u64 = 38;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const ENTRY_BYTES: u64 = 7;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const GCM_TAG_BYTES: u64 = 16;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const MAX_FRAME_PAGES: u64 = 1 << 20;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const MAX_FRAME_CHUNKS: u64 = 16_777_216;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const RECORD_FORMAT_V1: u8 = 1;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const RECORD_MODE_DERIVED: u8 = 0;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const RECORD_MODE_RANDOM: u8 = 1;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const RECORD_FIXED_HEADER_BYTES: usize = 7;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const RECORD_NONCE_BYTES: usize = 16;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const RECORD_SIV_TAG_BYTES: usize = 16;

/// Encodes a column ordinal into its non-zero chunk-table code, refusing overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(code) ==> (column < u16::MAX && code == column + 1 && code != 0),
    out is None <==> column == u16::MAX,
))]
pub(crate) fn column_code(column: u16) -> Option<u16> {
    if column == u16::MAX { None } else { Some(column + 1) }
}

/// Whether a chunk-table code designates a whole-page chunk rather than a column chunk.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> code == 0))]
pub(crate) fn code_is_page(code: u16) -> bool {
    code == 0
}

/// Whether the fixed frame header's page and chunk counts lie within bounds and cover at least one chunk per page.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (pages > 0 && (pages as u64) <= MAX_FRAME_PAGES
        && (chunks as u64) <= MAX_FRAME_CHUNKS && chunks >= pages),
))]
pub(crate) fn counts_valid(pages: u32, chunks: u32) -> bool {
    pages != 0
        && (pages as u64) <= MAX_FRAME_PAGES
        && (chunks as u64) <= MAX_FRAME_CHUNKS
        && chunks >= pages
}

/// Whether a page layout's page and chunk counts fit within frame limits.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (pages > 0 && (pages as u64) <= MAX_FRAME_PAGES
        && (chunks as u64) <= MAX_FRAME_CHUNKS),
))]
pub(crate) fn layout_counts_valid(pages: usize, chunks: usize) -> bool {
    pages != 0
        && (pages as u64) <= MAX_FRAME_PAGES
        && (chunks as u64) <= MAX_FRAME_CHUNKS
}

/// Total frame header byte length (fixed prefix + chunk table) for `chunks` chunks.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(total) ==> total as int == FIXED_HEADER_BYTES as int + (chunks as int) * (ENTRY_BYTES as int),
    out is None <==> (FIXED_HEADER_BYTES as int + (chunks as int) * (ENTRY_BYTES as int) > u64::MAX as int),
))]
pub(crate) fn header_bytes_for(chunks: u64) -> Option<u64> {
    if chunks > (u64::MAX - FIXED_HEADER_BYTES) / ENTRY_BYTES {
        return None;
    }
    Some(FIXED_HEADER_BYTES + chunks * ENTRY_BYTES)
}

/// Total stored byte length of a framed object: `header + chunks * GCM_TAG_BYTES + plaintext`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(total) ==> total as int == header as int + (chunks as int) * (GCM_TAG_BYTES as int) + plaintext as int,
    out is None <==> (header as int + (chunks as int) * (GCM_TAG_BYTES as int) + plaintext as int > u64::MAX as int),
))]
pub(crate) fn stored_length(header: u64, plaintext: u64, chunks: u64) -> Option<u64> {
    if chunks > u64::MAX / GCM_TAG_BYTES {
        return None;
    }
    let tags = chunks * GCM_TAG_BYTES;
    if header > u64::MAX - tags {
        return None;
    }
    let overhead = header + tags;
    if plaintext > u64::MAX - overhead {
        return None;
    }
    Some(overhead + plaintext)
}

/// Where the plaintext of a chunk of `length` bytes ends, and the next one starts.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(end) ==> end as int == start as int + length as int,
    out is None <==> start as int + length as int > u64::MAX as int,
))]
pub(crate) fn chunk_end(start: u64, length: u32) -> Option<u64> {
    if start > u64::MAX - length as u64 { None } else { Some(start + length as u64) }
}

/// Stored byte length of one chunk: its plaintext and its authentication tag.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int == length as int + GCM_TAG_BYTES as int,
))]
pub(crate) fn sealed_chunk_bytes(length: u32) -> u64 {
    length as u64 + GCM_TAG_BYTES
}

/// Advances the page ordinal across one chunk-table entry, enforcing contiguous 0-based page boundaries.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(next) ==> (
        (starts_page == 1 && current is None && next == 0)
        || (starts_page == 1 && (current matches Some(prev) && prev < u32::MAX && next == prev + 1))
        || (starts_page == 0 && (current matches Some(cur) && next == cur))
    ),
    out is None <==> !(
        (starts_page == 1 && current is None)
        || (starts_page == 1 && (current matches Some(prev) && prev < u32::MAX))
        || (starts_page == 0 && current is Some)
    ),
))]
pub(crate) fn next_entry_page(starts_page: u8, current: Option<u32>) -> Option<u32> {
    match (starts_page, current) {
        (1, None) => Some(0),
        (1, Some(previous)) => if previous < u32::MAX { Some(previous + 1) } else { None },
        (0, Some(page)) => Some(page),
        _ => None,
    }
}

/// Whether the parsed chunk table tiles `expected_length` plaintext bytes and `expected_pages` pages.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (final_start == expected_length
        && (last_page matches Some(p) && p < u32::MAX && p + 1 == expected_pages)),
))]
pub(crate) fn table_tiles(
    final_start: u64,
    expected_length: u64,
    last_page: Option<u32>,
    expected_pages: u32,
) -> bool {
    if final_start != expected_length {
        return false;
    }
    match last_page {
        Some(p) => p < u32::MAX && p + 1 == expected_pages,
        None => false,
    }
}

/// Whether a plaintext byte range `start..end` lies within a frame of length `length`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (start <= end && end <= length)))]
pub(crate) fn plaintext_range_valid(start: u64, end: u64, length: u64) -> bool {
    start <= end && end <= length
}

/// Whether a non-empty chunk range `start..end` lies within `chunk_count` chunks.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (start < end && end <= chunk_count)))]
pub(crate) fn chunk_range_valid(start: usize, end: usize, chunk_count: usize) -> bool {
    start < end && end <= chunk_count
}

/// Only the last ordinal of the entire frame authenticates the end marker.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (chunk as int + 1 == chunk_count as int),
))]
pub(crate) fn is_final_chunk(chunk: usize, chunk_count: usize) -> bool {
    chunk_count != 0 && chunk == chunk_count - 1
}

/// Exact sealed byte length for a single-value record.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    ({
        let overhead: int = RECORD_FIXED_HEADER_BYTES as int
            + (if random { RECORD_NONCE_BYTES as int } else { 0int })
            + RECORD_SIV_TAG_BYTES as int;
        &&& (out matches Some(total) ==> total as int == overhead + plaintext_bytes as int)
        &&& (out is None <==> overhead + plaintext_bytes as int > usize::MAX as int)
    }),
))]
pub(crate) const fn record_sealed_size(random: bool, plaintext_bytes: usize) -> Option<usize> {
    let header = RECORD_FIXED_HEADER_BYTES + if random { RECORD_NONCE_BYTES } else { 0 };
    let overhead = header + RECORD_SIV_TAG_BYTES;
    if plaintext_bytes > usize::MAX - overhead {
        None
    } else {
        Some(overhead + plaintext_bytes)
    }
}

/// Header byte length for a record wire envelope given its format and nonce mode byte.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Some(RECORD_FIXED_HEADER_BYTES) <==> (format == RECORD_FORMAT_V1 && mode == RECORD_MODE_DERIVED),
    out == Some((RECORD_FIXED_HEADER_BYTES + RECORD_NONCE_BYTES) as usize) <==> (format == RECORD_FORMAT_V1 && mode == RECORD_MODE_RANDOM),
    out is None <==> (format != RECORD_FORMAT_V1 || (mode != RECORD_MODE_DERIVED && mode != RECORD_MODE_RANDOM)),
))]
pub(crate) fn record_header_len(format: u8, mode: u8) -> Option<usize> {
    if format != RECORD_FORMAT_V1 {
        return None;
    }
    match mode {
        RECORD_MODE_DERIVED => Some(RECORD_FIXED_HEADER_BYTES),
        RECORD_MODE_RANDOM => Some(RECORD_FIXED_HEADER_BYTES + RECORD_NONCE_BYTES),
        _ => None,
    }
}

/// Plaintext payload length of a deterministic record given its mode byte and ciphertext length.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(len) ==> (mode == RECORD_MODE_DERIVED
        && ciphertext_len >= RECORD_SIV_TAG_BYTES
        && len == ciphertext_len - RECORD_SIV_TAG_BYTES),
    out is None <==> (mode != RECORD_MODE_DERIVED || ciphertext_len < RECORD_SIV_TAG_BYTES),
))]
pub(crate) fn derived_payload_len(mode: u8, ciphertext_len: usize) -> Option<usize> {
    if mode != RECORD_MODE_DERIVED || ciphertext_len < RECORD_SIV_TAG_BYTES {
        return None;
    }
    Some(ciphertext_len - RECORD_SIV_TAG_BYTES)
}
