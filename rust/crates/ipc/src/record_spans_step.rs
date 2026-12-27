//! Arrow V5 spans use one alignment for the metadata and every buffer in the body.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
pub(super) enum Alignment { Eight, SixtyFour }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out matches Some(Alignment::Eight)) <==> bytes == 8,
    (out matches Some(Alignment::SixtyFour)) <==> bytes == 64,
    out is None <==> bytes != 8 && bytes != 64,
))]
pub(super) fn valid_alignment(bytes: usize) -> Option<Alignment> {
    match bytes {
        8 => Some(Alignment::Eight),
        64 => Some(Alignment::SixtyFour),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if alignment is Eight { 8usize } else { 64usize },
))]
pub(super) fn width(alignment: Alignment) -> usize {
    match alignment { Alignment::Eight => 8, Alignment::SixtyFour => 64 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (alignment is Eight && stream == 8 || alignment is SixtyFour && stream == 64),
))]
pub(super) fn stream_alignment(alignment: Alignment, stream: usize) -> bool {
    width(alignment) == stream
}

/// Even a record with no fields needs a descriptor for each input page.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if columns > 0 { columns } else { 1usize },
))]
pub(super) fn descriptor_columns(columns: usize) -> usize {
    if columns == 0 { 1 } else { columns }
}

/// One descriptor per page and field, including the slot for a page with no columns.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> pages * 512 <= usize::MAX && pages * 512 * columns <= usize::MAX,
    out matches Some(total) ==> total == pages * 512 * (if columns == 0 { 1int } else { columns as int }),
))]
pub(super) fn page_descriptors(pages: usize, columns: usize) -> Option<usize> {
    let block = pages.checked_mul(512)?;
    block.checked_mul(descriptor_columns(columns))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    rows as int <= 8 * (out as int) && 8 * (out as int) < rows as int + 8,
))]
pub(super) fn bitmap_bytes(rows: usize) -> usize {
    if rows == 0 { 0 } else { (rows - 1) / 8 + 1 }
}

/// The Boolean payload needs a second bitmap beside the validity bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !boolean ==> out == 0,
    boolean ==> (rows as int <= 8 * (out as int) && 8 * (out as int) < rows as int + 8),
))]
pub(super) fn value_scratch(boolean: bool, rows: usize) -> usize {
    if boolean { bitmap_bytes(rows) } else { 0 }
}

/// The validity bitmap and any Boolean payload round up separately.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures ({
    let marks = (rows as int + 7) / 8;
    let bound = 4096 + 512 * sources + marks + (if boolean { marks } else { 0int });
    match out { Some(total) => total == bound, None => bound > usize::MAX }
})))]
pub(super) fn column_allocation(sources: usize, rows: usize, boolean: bool) -> Option<usize> {
    let descriptors = sources.checked_mul(512)?.checked_add(4096)?;
    let marks = bitmap_bytes(rows);
    let payload = value_scratch(boolean, rows);
    descriptors.checked_add(marks)?.checked_add(payload)
}

/// An offset vector needs one terminal word even when it describes no rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> rows < usize::MAX && (rows + 1) * width <= usize::MAX,
    out matches Some((count, bytes)) ==> count == rows + 1 && bytes == count * width,
))]
pub(super) fn offset_storage(rows: usize, width: usize) -> Option<(usize, usize)> {
    let count = rows.checked_add(1)?;
    let bytes = count.checked_mul(width)?;
    Some((count, bytes))
}

/// Arrow slices take a starting position and a length, both in units of the stored element.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> offset * width <= usize::MAX && rows * width <= usize::MAX,
    out matches Some((start, length)) ==> start == offset * width && length == rows * width,
))]
pub(super) fn fixed_span(offset: usize, rows: usize, width: usize) -> Option<(usize, usize)> {
    let start = offset.checked_mul(width)?;
    let length = rows.checked_mul(width)?;
    Some((start, length))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (nulls > 0)))]
// lean-link: arrow_validity = RTDB.Read.ValueColumns.needsMask
pub(super) fn needs_validity(nulls: usize) -> bool { nulls != 0 }

/// A single source can lend its offsets only when its values already start at zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (rows > 0 && first == Some(0usize)),
))]
// lean-link: arrow_validity = RTDB.Read.ValueColumns.shareOffsets
pub(super) fn share_offsets(rows: usize, first: Option<usize>) -> bool {
    rows != 0 && matches!(first, Some(0))
}

/// An empty selection has no trailing bits, and an all-valid source needs no validity buffer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (nulls > 0 && rows > 0)))]
// lean-link: arrow_validity = RTDB.Read.ValueColumns.inspectSpan
pub(super) fn inspect_tail(nulls: usize, rows: usize) -> bool {
    needs_validity(nulls) && rows != 0
}

/// The terminal offset is one past the last selected row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> start as int + rows as int > usize::MAX as int,
    out matches Some(index) ==> index as int == start as int + rows as int,
))]
pub(super) fn tail_index(start: usize, rows: usize) -> Option<usize> {
    start.checked_add(rows)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (set == rows)))]
// lean-link: arrow_validity = RTDB.Read.ValueColumns.sameExtent
pub(super) fn all_valid(set: usize, rows: usize) -> bool { set == rows }

/// Only a mismatched bitmap needs a population count.
/// Its tail can be ignored precisely when the slice needs no validity bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (mismatch is None || mismatch == Some(rows)),
))]
// lean-link: arrow_validity = RTDB.Read.ValueColumns.exactTail
pub(super) fn exact_tail(mismatch: Option<usize>, rows: usize) -> bool {
    match mismatch {
        None => true,
        Some(ones) => all_valid(ones, rows),
    }
}

#[cfg(verus_keep_ghost)]
verus! {

/// The first aligned position at or beyond this many payload bytes, before the address-space check.
pub(super) open spec fn boundary(bytes: usize, alignment: Alignment) -> int {
    if alignment is Eight {
        ((bytes as int + 7) / 8) * 8
    } else {
        ((bytes as int + 63) / 64) * 64
    }
}

}

/// Calculate the gap without rounding the byte count past the address space.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out < 64,
    bytes + out == boundary(bytes, alignment),
    alignment is Eight ==> out < 8 && (bytes as int + out as int) % 8 == 0,
    alignment is SixtyFour ==> (bytes as int + out as int) % 64 == 0,
))]
pub(super) fn padding(bytes: usize, alignment: Alignment) -> usize {
    let width = width(alignment);
    let used = bytes % width;
    if used == 0 { 0 } else { width - used }
}

/// The planner charges exactly the payload and the zero bytes emitted by the writer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> boundary(bytes, alignment) > usize::MAX,
    out matches Some(end) ==> end == boundary(bytes, alignment)
        && bytes <= end < bytes + 64
        && (alignment is Eight ==> end < bytes + 8 && end % 8 == 0)
        && (alignment is SixtyFour ==> end % 64 == 0),
))]
pub(super) fn padded(bytes: usize, alignment: Alignment) -> Option<usize> {
    bytes.checked_add(padding(bytes, alignment))
}
