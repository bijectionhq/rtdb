//! Bounds, padding and buffer sizes for a borrowed Arrow IPC slice.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn size(bytes: int) -> Option<usize> {
    if 0 <= bytes <= usize::MAX { Some(bytes as usize) } else { None }
}

pub open spec fn valid(start: usize, end: usize, len: usize, depth: usize) -> bool {
    start <= end <= len && depth <= 64
}

pub open spec fn reusable(first: usize, end: usize, last: Option<usize>) -> bool {
    last is None || (first == 0 && last == Some(end))
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == size(field * 4 + 1024),
))]
pub(crate) fn scratch(field: usize) -> Option<usize> {
    match field.checked_mul(4) {
        Some(bytes) => bytes.checked_add(1024),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> valid(start, end, len, depth),
))]
pub(crate) fn allowed(start: usize, end: usize, len: usize, depth: usize) -> bool {
    start <= end && end <= len && depth <= 64
}

/// The offset slice includes the boundary after the last row, even for an empty selection.
#[allow(clippy::indexing_slicing, reason = "Both endpoints exist after the empty check.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> offsets@.len() > 0 && 0 <= offsets@[0] <= offsets@.last(),
    out matches Some(span) ==> span.start == offsets@[0] && span.end == offsets@.last(),
))]
pub(super) fn list_range(offsets: &[i32]) -> Option<std::ops::Range<usize>> {
    if offsets.is_empty() { return None; }
    let start = offsets[0];
    let end = offsets[offsets.len() - 1];
    if start < 0 || end < start { return None; }
    Some(start as usize..end as usize)
}

/// Child slots of a fixed-size list, or bytes of a fixed-width value.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> offset + first <= usize::MAX
        && (offset + first) * width + count * width <= usize::MAX,
    out matches Some(span) ==> span.start == (offset + first) * width
        && span.end == span.start + count * width,
))]
pub(super) fn fixed_range(offset: usize, first: usize, count: usize, width: usize) -> Option<std::ops::Range<usize>> {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert((offset + first) * width >= 0) by (nonlinear_arith);
        assert(count * width >= 0) by (nonlinear_arith);
    }
    let row = offset.checked_add(first)?;
    let start = row.checked_mul(width)?;
    let length = count.checked_mul(width)?;
    Some(start..start.checked_add(length)?)
}

/// Arrow packs booleans least significant bit first. Missing bytes cannot witness zero padding.
#[allow(clippy::indexing_slicing, reason = "The byte index is checked against the buffer length.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> {
        let bit = offset + row;
        bit <= usize::MAX && bit / 8 < bytes@.len() && (bytes@[bit / 8] & (1u8 << ((bit % 8) as u8))) == 0
    },
))]
pub(super) fn clear_bit(bytes: &[u8], offset: usize, row: usize) -> bool {
    let bit = match offset.checked_add(row) { Some(bit) => bit, None => return false };
    let at = bit / 8;
    at < bytes.len() && bytes[at] & (1u8 << ((bit % 8) as u8)) == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!present ==> start == end),
))]
pub(crate) fn clean_list(present: bool, start: i32, end: i32) -> bool {
    present || start == end
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (nulls == 0 && !unsupported),
))]
pub(crate) fn map_keys(nulls: usize, unsupported: bool) -> bool {
    !unsupported && nulls == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (has_nulls && !nullable),
))]
pub(crate) fn copy_validity(has_nulls: bool, nullable: bool) -> bool {
    has_nulls && !nullable
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> reusable(first, end, last),
))]
pub(crate) fn reuse_ends(first: usize, end: usize, last: Option<usize>) -> bool {
    match last { None => true, Some(value) => first == 0 && value == end }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == size(if offsets { rows + 1 } else { rows as int }),
))]
pub(crate) fn offset_count(rows: usize, offsets: bool) -> Option<usize> {
    if offsets { rows.checked_add(1) } else { Some(rows) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == size(count * width),
))]
pub(crate) fn buffer_bytes(count: usize, width: usize) -> Option<usize> {
    count.checked_mul(width)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == size(end - start),
))]
pub(crate) fn payload_bytes(start: usize, end: usize) -> Option<usize> {
    end.checked_sub(start)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == size(bytes + extra),
))]
pub(crate) fn body_with(bytes: usize, extra: usize) -> Option<usize> {
    bytes.checked_add(extra)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bits / 8 + if bits % 8 == 0 { 0int } else { 1int },
))]
pub(crate) fn bitmap_bytes(bits: usize) -> usize {
    if bits % 8 == 0 { bits / 8 } else { bits / 8 + 1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if bytes + mask > usize::MAX { None }
        else { Some(((bytes + mask) as usize) & !mask) },
))]
pub(crate) fn aligned_bytes(bytes: usize, mask: usize) -> Option<usize> {
    match bytes.checked_add(mask) {
        Some(sum) => Some(sum & !mask),
        None => None,
    }
}
