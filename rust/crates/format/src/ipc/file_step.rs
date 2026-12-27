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
