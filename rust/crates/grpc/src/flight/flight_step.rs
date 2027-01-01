//! What a Flight upload may allocate, and what a flat column of it has to hold.
//!
//! `verification/verus/w20_c07_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The buffers of a column without children.
pub(crate) enum FlatLayout {
    Null,
    Bits,
    Fixed(usize),
    Offsets(usize),
}

#[cfg(verus_keep_ghost)]
verus! {
/// The number, or none where the machine cannot count it.
pub open spec fn counted(bytes: int) -> Option<usize> {
    if 0 <= bytes <= usize::MAX { Some(bytes as usize) } else { None }
}

pub open spec fn offsets_bytes(rows: usize, width: usize) -> int {
    if rows == 0 { 0 } else { (rows + 1) * width }
}
}

/// The room for the header of a message, and for what is decoded from it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == counted(8192 + header * 64),
))]
pub(crate) fn header_charge(header: usize) -> Option<usize> {
    let scaled = match header.checked_mul(64) {
        Some(scaled) => scaled,
        None => return None,
    };
    scaled.checked_add(8192)
}

/// The room for a copy of the body. Arrow rounds the copy of a misaligned body up to 64 bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == counted(body + 63),
))]
pub(crate) fn body_charge(body: usize) -> Option<usize> {
    body.checked_add(63)
}

/// The room for one buffer: its decoded bytes, a copy that aligns them, and what allocations round up.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == counted(decoded * 4 + 512),
))]
pub(crate) fn buffer_charge(decoded: usize) -> Option<usize> {
    let scaled = match decoded.checked_mul(4) {
        Some(scaled) => scaled,
        None => return None,
    };
    scaled.checked_add(512)
}

/// The room for the descriptors of a flat column and of what owns it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == counted(field * 8 + 4096),
))]
pub(crate) fn column_charge(field: usize) -> Option<usize> {
    let scaled = match field.checked_mul(8) {
        Some(scaled) => scaled,
        None => return None,
    };
    scaled.checked_add(4096)
}

/// The room for the descriptors of a node with children, by its length.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == counted((length + 1) * 4096),
))]
pub(crate) fn node_charge(length: usize) -> Option<usize> {
    let entries = match length.checked_add(1) {
        Some(entries) => entries,
        None => return None,
    };
    entries.checked_mul(4096)
}

/// Only a whole V5 dictionary can use the single-column bound.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> v5 && !delta,
))]
pub(super) fn whole_dictionary(v5: bool, delta: bool) -> bool {
    v5 && !delta
}

/// A missing ID cannot stand for dictionary zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> named == Some(requested),
))]
pub(super) fn names_dictionary(named: Option<i64>, requested: i64) -> bool {
    match named {
        Some(id) => id == requested,
        None => false,
    }
}

/// The columns of a batch whose every column is flat: those of its schema, or the one of a dictionary.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match record { Some(columns) => Some(columns), None => if dictionary { Some(1usize) } else { None } },
))]
pub(crate) fn flat_columns(record: Option<usize>, dictionary: bool) -> Option<usize> {
    match record {
        Some(columns) => Some(columns),
        None => if dictionary { Some(1) } else { None },
    }
}

/// The bytes of one bit for each row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out * 8 >= rows, out * 8 < rows + 8,
))]
pub(crate) fn bitmap_bytes(rows: usize) -> usize {
    let whole = rows / 8;
    if rows % 8 == 0 { whole } else { whole + 1 }
}

/// Whether a column has a validity buffer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(*layout is Null),
))]
pub(crate) fn has_validity(layout: &FlatLayout) -> bool {
    match layout {
        FlatLayout::Null => false,
        FlatLayout::Bits | FlatLayout::Fixed(_) | FlatLayout::Offsets(_) => true,
    }
}

/// The fewest bytes of the offsets of a column: one offset more than it has rows, and none where it has no row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(bytes) ==> bytes == offsets_bytes(rows, width),
        out is None ==> rows == usize::MAX || offsets_bytes(rows, width) > usize::MAX,
))]
pub(crate) fn least_offsets(rows: usize, width: usize) -> Option<usize> {
    if rows == 0 { return Some(0); }
    let entries = match rows.checked_add(1) {
        Some(entries) => entries,
        None => return None,
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(entries * width == (rows + 1) * width) by (nonlinear_arith) requires entries == rows + 1;
    }
    entries.checked_mul(width)
}

/// Whether a buffer holds whole offsets only.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> width > 0 && bytes as int % width as int == 0,
))]
pub(crate) fn whole_offsets(bytes: usize, width: usize) -> bool {
    width != 0 && bytes % width == 0
}

/// Whether a buffer is as long as its layout requires.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> least <= length,
))]
pub(crate) fn holds_layout(length: usize, least: usize) -> bool {
    length >= least
}

/// Whether a node leaves its nulls uncounted, so that its header is rewritten before Arrow reads it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> nulls < 0,
))]
pub(crate) fn is_uncounted(nulls: i64) -> bool {
    nulls < 0
}

pub(super) enum Payload { Empty, Schema, Dictionary, Batch }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if empty { Some(Payload::Empty) } else if schema { Some(Payload::Schema) }
        else if dictionary { Some(Payload::Dictionary) } else if batch { Some(Payload::Batch) } else { None },
))]
pub(super) fn payload(empty: bool, schema: bool, dictionary: bool, batch: bool) -> Option<Payload> {
    if empty { Some(Payload::Empty) }
    else if schema { Some(Payload::Schema) }
    else if dictionary { Some(Payload::Dictionary) }
    else if batch { Some(Payload::Batch) }
    else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is None <==> width < 0,
        out matches Some(n) ==> n == width,
))]
pub(super) fn binary_width(width: i32) -> Option<usize> {
    if width < 0 { None } else { Some(width as usize) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if counts is Some { counts->0 } else { 0usize },
))]
pub(super) fn variadic_count(counts: Option<usize>) -> usize {
    match counts { Some(n) => n, None => 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is None <==> start > length || length - start < 8,
        out matches Some(end) ==> end == start + 8 && end <= length,
))]
pub(super) fn prefix_end(start: usize, length: usize) -> Option<usize> {
    if start <= length && length - start >= 8 { Some(start + 8) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == counted(128 + columns * width),
))]
pub(super) fn layout_storage(columns: usize, width: usize) -> Option<usize> {
    match columns.checked_mul(width) {
        Some(bytes) => bytes.checked_add(128),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == counted(prior + field * 8 + 4096),
))]
pub(super) fn add_descriptor(prior: usize, field: usize) -> Option<usize> {
    match column_charge(field) {
        Some(bytes) => prior.checked_add(bytes),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (remaining == 0),
))]
pub(super) fn consumed_all(remaining: usize) -> bool {
    remaining == 0
}
