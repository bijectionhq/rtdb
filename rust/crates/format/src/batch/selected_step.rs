//! The sizes, offsets and spans by which put cells are gathered into one column, and when a child array may stay as it lies.
//!
//! `verification/verus/w18_c07_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Scalar sizing must refuse a field with no possible value, even when the payload would cost zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (!empty_type || nullable)))]
// lean-link: arrow_validity = RTDB.Read.ValueColumns.bottomRead
pub(super) fn readable_field(empty_type: bool, nullable: bool) -> bool {
    !empty_type || nullable
}

/// Charge the entry and both copies of its name before descending into the child.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> total + slot + 2 * name_bytes > usize::MAX,
        out matches Some(bytes) ==> bytes == total + slot + 2 * name_bytes,
))]
pub(super) fn struct_prefix(total: usize, slot: usize, name_bytes: usize) -> Option<usize> {
    let entry = match total.checked_add(slot) {
        Some(bytes) => bytes,
        None => return None,
    };
    match name_bytes.checked_mul(2) {
        Some(names) => entry.checked_add(names),
        None => None,
    }
}

/// A dense union reads just one leg, but every leg must have a bound.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> child is None,
        child matches Some(bytes) ==> out == Some(if prior < bytes { bytes } else { prior }),
))]
pub(super) fn union_ceiling(prior: usize, child: Option<usize>) -> Option<usize> {
    match child {
        Some(bytes) => Some(if bytes > prior { bytes } else { prior }),
        None => None,
    }
}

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

/// The largest uniform read allowance per event, absent for an empty batch.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> rows == 0,
        out matches Some(limit) ==> rows > 0 && limit == usize::MAX / rows,
))]
pub(super) fn row_allowance(rows: usize) -> Option<usize> {
    if rows == 0 { None } else { Some(usize::MAX / rows) }
}

/// The gather plan keeps one cell descriptor per event.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> rows * descriptor > usize::MAX,
        out matches Some(bytes) ==> bytes == rows * descriptor,
))]
pub(super) fn plan_bytes(rows: usize, descriptor: usize) -> Option<usize> {
    rows.checked_mul(descriptor)
}

pub(super) enum FieldUse { Reader, Alias }

/// A cached reader needs eight copies of the field charge and a rewritten alias needs two.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        usage is Reader ==> (out is None <==> field * 8 > usize::MAX),
        usage is Alias ==> (out is None <==> field * 2 > usize::MAX),
        out matches Some(bytes) ==> bytes == if usage is Reader { field * 8 } else { field * 2 },
))]
pub(super) fn field_bytes(field: usize, usage: FieldUse) -> Option<usize> {
    match usage {
        FieldUse::Reader => field.checked_mul(8),
        FieldUse::Alias => field.checked_mul(2),
    }
}

/// A size ceiling is useful only for a row of the declared physical type.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (row < rows && same_type)))]
// lean-link: arrow_validity = RTDB.Read.ValueColumns.entryPresent
pub(super) fn plain_row(row: usize, rows: usize, same_type: bool) -> bool {
    row < rows && same_type
}

pub(super) enum Missing { Null, Undefined }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Undefined <==> bottom, out is Null <==> !bottom,
))]
pub(super) fn missing_kind(bottom: bool) -> Missing {
    if bottom { Missing::Undefined } else { Missing::Null }
}

/// A top-level missing cell must agree with the logical type before gathering.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (missing is Null && nullable) || (missing is Undefined && bottom),
))]
pub(super) fn accepts_missing(missing: Missing, nullable: bool, bottom: bool) -> bool {
    match missing {
        Missing::Null => nullable,
        Missing::Undefined => bottom,
    }
}

/// A repeated row shortcut is valid only for the same field of the same array.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> field && array && left == right,
))]
pub(super) fn same_slot(field: bool, array: bool, left: usize, right: usize) -> bool {
    field && array && left == right
}

/// Preserve both the field position and the Arrow tag of a unique match.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is None <==> another, !another ==> out == Some((position, tag)),
))]
pub(super) fn unique_leg(position: usize, tag: i8, another: bool) -> Option<(usize, i8)> {
    if another { None } else { Some((position, tag)) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> numeric && !extension))]
pub(super) fn may_pack(extension: bool, numeric: bool) -> bool {
    !extension && numeric
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: arrow_validity = RTDB.Read.ValueColumns.listSlots
pub open spec fn padding_count_spec(width: Option<usize>) -> usize {
    match width {
        Some(n) => n,
        None => 0,
    }
}
}

/// A masked list occupies its full fixed width, or no places for variable offsets.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == padding_count_spec(width),
        width is None ==> out == 0,
        width matches Some(n) ==> out == n,
))]
pub(super) fn padding_count(width: Option<usize>) -> usize {
    match width {
        Some(places) => places,
        None => 0,
    }
}
