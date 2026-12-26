//! The sizes, offsets and spans by which put cells are gathered into one column, and when a child array may stay as it lies.
//!
//! `verification/verus/w18_c07_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The most bytes that reading a sequence takes: `slot` for it, and `slot` and `child` for each of its elements. None where the
/// sum has no number.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(bytes) ==> bytes == (child + slot) * count + slot,
        out is None <==> child + slot > usize::MAX || (child + slot) * count + slot > usize::MAX,
))]
pub(super) fn sequence_ceiling(child: usize, count: usize, slot: usize) -> Option<usize> {
    if child > usize::MAX - slot {
        return None;
    }
    let element = child + slot;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(element * count == (child + slot) * count) by (nonlinear_arith) requires element == child + slot;
        assert(element * count >= 0) by (nonlinear_arith) requires element >= 0, count >= 0;
    }
    let elements = match element.checked_mul(count) {
        Some(elements) => elements,
        None => return None,
    };
    if elements > usize::MAX - slot { None } else { Some(elements + slot) }
}

/// The most bytes that reading a value of a fixed width takes: it is held as stored and once more. None for no width.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(bytes) ==> bytes == 2 * width,
        out is None <==> width < 0,
))]
pub(super) fn fixed_ceiling(width: i32) -> Option<usize> {
    if width < 0 { None } else { Some(width as usize * 2) }
}

/// Whether a column can be gathered without asking first what reading its cells takes. `plain`: the cell lies in its array and
/// has the type of its field. `seen`: the cell before it had the same field.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> plain && (seen || (ceiling matches Some(bytes) && bytes <= limit)),
))]
pub(super) fn defers_size(plain: bool, seen: bool, ceiling: Option<usize>, limit: usize) -> bool {
    let bounded = match ceiling {
        Some(bytes) => bytes <= limit,
        None => false,
    };
    plain && (seen || bounded)
}

/// The bytes that a copy takes before its first cell. None where they have no number.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(bytes) ==> bytes == field * 8 + 4096,
        out is None <==> field * 8 + 4096 > usize::MAX,
))]
pub(super) fn layout_bytes(field: usize) -> Option<usize> {
    if field > (usize::MAX - 4096) / 8 { None } else { Some(field * 8 + 4096) }
}

/// The bytes of a copy with one more cell, which is counted four times with its padding. None where they have no number.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(bytes) ==> bytes == total + (cell + padding) * 4,
        out is None <==> total + (cell + padding) * 4 > usize::MAX,
))]
pub(super) fn with_cell(total: usize, cell: usize, padding: usize) -> Option<usize> {
    if cell > usize::MAX - padding {
        return None;
    }
    let padded = cell + padding;
    if padded > usize::MAX / 4 {
        return None;
    }
    let copies = padded * 4;
    if total > usize::MAX - copies { None } else { Some(total + copies) }
}

/// Whether the first cell that no value of the type can be is told now. Otherwise the caller takes its path cell by cell,
/// which tells of an earlier fault first.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> gathers && (reserved || row == 0)))]
pub(super) fn tells_fault(gathers: bool, reserved: bool, row: usize) -> bool {
    gathers && (reserved || row == 0)
}

/// Whether a buffer holds these bytes and is no larger than a fresh one, whose size is rounded up to 64.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> length >= bytes && bytes <= capacity && capacity <= bytes + 63,
))]
pub(super) fn fits_buffer(length: usize, capacity: usize, bytes: usize) -> bool {
    length >= bytes && capacity >= bytes && capacity - bytes <= 63
}

/// The bytes of a bitmap over so many rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures rows <= out * 8, out * 8 < rows + 8))]
pub(super) fn bitmap_bytes(rows: usize) -> usize {
    if rows % 8 == 0 { rows / 8 } else { rows / 8 + 1 }
}

/// Whether the bits of the last byte that belong to no row are zero, as a fresh bitmap has them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> rows % 8 == 0 || (last matches Some(last) && last >> ((rows % 8) as u8) == 0),
))]
pub(super) fn is_clean_tail(last: Option<u8>, rows: usize) -> bool {
    let tail = (rows % 8) as u8;
    if tail == 0 {
        return true;
    }
    match last {
        Some(last) => last >> tail == 0,
        None => false,
    }
}

/// The offset of a list after one more of its rows. None where 32 bits do not hold it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires offset >= 0,
    ensures
        out matches Some(next) ==> next == offset + added && next >= offset,
        out is None <==> offset + added > i32::MAX,
))]
pub(super) fn next_offset(offset: i32, added: usize) -> Option<i32> {
    if added > (i32::MAX - offset) as usize { None } else { Some(offset + added as i32) }
}

/// Whether a span goes on where the one before it in the same array ended, so that both are one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_array && end == start))]
pub(super) fn extends_span(same_array: bool, end: usize, start: usize) -> bool {
    same_array && end == start
}

/// The places that a null row takes below a list. Only a list of a fixed width that is not zero has any.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == if width == Some(0usize) { None::<usize> } else { width },
))]
pub(super) fn masked_places(width: Option<usize>) -> Option<usize> {
    match width {
        Some(places) => if places == 0 { None } else { Some(places) },
        None => None,
    }
}

/// Whether the two ends of so many ranges have offsets of 32 bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> 2 * rows <= i32::MAX))]
pub(super) fn ranges_fit(rows: usize) -> bool {
    rows <= i32::MAX as usize / 2
}
