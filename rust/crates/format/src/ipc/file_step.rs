//! Pure verified decision steps of the files of stored events.
//!
//! Covers sparse-file range bounds, the agreement of a file with its published directory, event markers, the decode route
//! of a page under an event projection, and the narrowing of a put.
//!
//! `verification/verus/format_col_engine_steps` mounts this file and `rust/crates/format` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Routing choice for decoding one Arrow file page when an event projection may be active.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum FilePageRoute {
    FullPage,
    SelectDecoded,
    DirectProjected,
}

/// Whether `SparseFile::read` has work to do at `position` within a file of `length` bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> !buffer_empty && position < length,
))]
pub fn sparse_read_in_bounds(buffer_empty: bool, position: u64, length: u64) -> bool {
    !buffer_empty && position < length
}

/// Whether a sparse-file range `[start, start + range_len)` covers `position` without overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (position >= start && (position - start) < range_len),
))]
pub fn sparse_range_covers(start: u64, range_len: u64, position: u64) -> bool {
    position >= start && position - start < range_len
}

/// The oldest prefix to drain so that at most the newest `keep` fetched ranges remain.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= held,
        held - out == if keep < held { keep as int } else { held as int },
))]
pub(super) fn discard_ranges(held: usize, keep: usize) -> usize {
    held.saturating_sub(keep)
}

/// A relative seek can pass EOF but cannot leave the unsigned address space.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> 0 <= base as int + delta as int <= u64::MAX,
        out matches Some(at) ==> at as int == base as int + delta as int,
))]
pub(super) fn relative_seek(base: u64, delta: i64) -> Option<u64> {
    base.checked_add_signed(delta)
}

/// The byte within a fetched range, including when its mathematical end exceeds u64::MAX.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> start <= position < start as int + length as int,
        out matches Some(offset) ==> offset < length && start as int + offset as int == position,
))]
pub(super) fn sparse_offset(start: u64, length: usize, position: u64) -> Option<usize> {
    if sparse_range_covers(start, length as u64, position) {
        Some((position - start) as usize)
    } else {
        None
    }
}

/// The length of a view into the retained file, including an empty view at EOF.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> start <= end <= available,
        out matches Some(len) ==> start as int + len as int == end && end <= available,
))]
pub(super) fn retained_block_len(start: usize, end: usize, available: usize) -> Option<usize> {
    if end > available { return None; }
    end.checked_sub(start)
}

/// Encoded sizes and decode bounds are both indexed by file page number.
#[allow(clippy::indexing_slicing, reason = "The page is checked against this inventory.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> page < sizes@.len(),
        out matches Some(bytes) ==> page < sizes@.len() && bytes == sizes@[page as int],
))]
pub(super) fn page_bytes(sizes: &[usize], page: usize) -> Option<usize> {
    if page >= sizes.len() { return None; }
    Some(sizes[page])
}

/// Claim the current page before attempting the read, even if decoding later fails.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> page < count,
        out matches Some(next) ==> next == page + 1 && next <= count,
))]
pub(super) fn advance_page(page: usize, count: usize) -> Option<usize> {
    if page >= count { return None; }
    Some(page + 1)
}

/// Whether an open `ArrowFile` matches the published `PageDirectory` footer inventory.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (
            same_schema
            && same_version
            && same_blocks
            && same_dicts
            && block_count == digest_count
        ),
))]
pub fn directory_matches_footer(
    same_schema: bool,
    same_version: bool,
    same_blocks: bool,
    same_dicts: bool,
    block_count: usize,
    digest_count: usize,
) -> bool {
    same_schema && same_version && same_blocks && same_dicts && block_count == digest_count
}

/// Whether an IPC schema contains both event marker columns (`_iid` and `op`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (has_iid && has_op),
))]
pub fn has_event_markers(has_iid: bool, has_op: bool) -> bool {
    has_iid && has_op
}

/// Selects the decode path for `PageDecoder::decode_file_page`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is FullPage <==> !has_event_projection,
        out is SelectDecoded <==> (has_event_projection && non_identity_projection),
        out is DirectProjected <==> (has_event_projection && !non_identity_projection),
))]
pub fn file_page_decode_route(
    has_event_projection: bool,
    non_identity_projection: bool,
) -> FilePageRoute {
    if !has_event_projection {
        FilePageRoute::FullPage
    } else if non_identity_projection {
        FilePageRoute::SelectDecoded
    } else {
        FilePageRoute::DirectProjected
    }
}

/// Whether a union leg qualifies for narrowing the `put` struct projection.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (is_put_leg && is_struct && has_omitted_field),
))]
pub fn narrow_put_matches(
    is_put_leg: bool,
    is_struct: bool,
    has_omitted_field: bool,
) -> bool {
    is_put_leg && is_struct && has_omitted_field
}
