//! How many cells, children and offsets a funded column holds, and which of them its Arrow layout can name.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The end of the group of at most `most` cells that begins at `start`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        start + most < rows ==> out == start + most,
        start + most >= rows ==> out == rows,
))]
pub(super) fn group_end(start: usize, most: usize, rows: usize) -> usize {
    if start < rows && most < rows - start { start + most } else { rows }
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: column_cell = RTDB.Read.ValueColumns.listSlots
pub open spec fn list_slots_spec(holds: Option<usize>, fixed: Option<usize>) -> usize {
    match holds {
        Some(count) => count,
        None => match fixed {
            Some(width) => width,
            None => 0,
        },
    }
}
}

/// A present list takes its own children, even when empty.
/// A missing list takes the fixed width or zero for a variable-width list.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == list_slots_spec(holds, fixed),
        holds matches Some(children) ==> out == children,
        holds is None && fixed is Some ==> out == fixed->Some_0,
        holds is None && fixed is None ==> out == 0,
))]
pub(crate) fn list_slots(holds: Option<usize>, fixed: Option<usize>) -> usize {
    match (holds, fixed) {
        (Some(children), _) => children,
        (None, Some(children)) => children,
        (None, None) => 0,
    }
}

/// `total` and `more` together. `None` where no index reaches that far.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> total + more <= usize::MAX,
        out matches Some(sum) ==> sum == total + more,
))]
pub(crate) fn summed(total: usize, more: usize) -> Option<usize> {
    if more > usize::MAX - total { None } else { Some(total + more) }
}

/// The bytes of a column of texts after another value. `None` where a 32-bit offset does not reach that far.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> total + more <= i32::MAX,
        out matches Some(sum) ==> sum == total + more,
))]
pub(super) fn text_bytes(total: usize, more: usize) -> Option<usize> {
    match summed(total, more) {
        Some(sum) => if sum <= i32::MAX as usize { Some(sum) } else { None },
        None => None,
    }
}

/// Whether the offsets and the bytes of a column share one allocation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> bytes <= most,
))]
pub(super) fn shares_slab(bytes: usize, most: usize) -> bool {
    bytes <= most
}

/// The offsets of `rows` values, and the 32-bit words that hold them with `bytes` bytes behind. `None` where no index
/// reaches that far.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> rows + 1 + (bytes + 3) / 4 <= usize::MAX,
        out matches Some(room) ==> room.0 == rows + 1 && room.1 == rows + 1 + (bytes + 3) / 4,
))]
pub(super) fn slab_words(rows: usize, bytes: usize) -> Option<(usize, usize)> {
    let whole = bytes / 4;
    let words = if bytes % 4 == 0 { whole } else { whole + 1 };
    match summed(rows, 1) {
        Some(offsets) => match summed(offsets, words) {
            Some(total) => Some((offsets, total)),
            None => None,
        },
        None => None,
    }
}

/// Whether a list of this fixed `width` has no child, so that no packed child array is built for it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (width is Some && width->Some_0 <= 0),
))]
pub(super) fn has_no_child(width: Option<i32>) -> bool {
    match width { Some(width) => width <= 0, None => false }
}

/// Whether a list of `children` has the width of its layout. Without a fixed width any has.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        width is None ==> out,
        width is Some ==> (out <==> children == width->Some_0),
))]
pub(super) fn fits_width(width: Option<i32>, children: usize) -> bool {
    match width {
        Some(width) => width >= 0 && children == width as usize,
        None => true,
    }
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: column_cell = RTDB.Read.ValueColumns.maskedWidth
pub open spec fn padding_spec(width: Option<int>) -> int {
    match width {
        Some(n) => if n > 0 { n } else { 0 },
        None => 0,
    }
}
}

/// How many children stand in for an absent list.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out as int == padding_spec(match width { Some(n) => Some(n as int), None => None }),
        width is Some && width->Some_0 > 0 ==> out == width->Some_0,
        width is None || width->Some_0 <= 0 ==> out == 0,
))]
pub(crate) fn padding(width: Option<i32>) -> usize {
    match width {
        Some(width) if width > 0 => width as usize,
        _ => 0,
    }
}

/// The room for the offsets of `rows` lists: one before the first and one behind each. A layout of a fixed width has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        fixed ==> out == 0,
        !fixed && rows < usize::MAX ==> out == rows + 1,
        !fixed && rows == usize::MAX ==> out == rows,
))]
pub(super) fn offset_room(fixed: bool, rows: usize) -> usize {
    if fixed {
        0
    } else if rows < usize::MAX {
        rows + 1
    } else {
        rows
    }
}

/// Whether a column of `groups` parts has to be put together.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (groups == 0 || groups == 1),
))]
pub(super) fn has_parts(groups: usize) -> bool {
    groups > 1
}

/// A time as a 32-bit column stores it. `None` where it does not fit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> i32::MIN <= value <= i32::MAX,
        out matches Some(stored) ==> stored == value,
))]
pub(super) fn time32(value: i64) -> Option<i32> {
    if value < i32::MIN as i64 || value > i32::MAX as i64 { None } else { Some(value as i32) }
}

/// A missing value occupies no bytes but requires a validity bitmap.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        width is None ==> out == Some((total, true)),
        width matches Some(n) ==> (out is Some <==> total + n <= i32::MAX),
        width matches Some(n) ==> (out matches Some(next) ==> next.0 == total + n && next.1 == nullable),
))]
pub(super) fn byte_extent(total: usize, nullable: bool, width: Option<usize>) -> Option<(usize, bool)> {
    match width {
        None => Some((total, true)),
        Some(n) => match text_bytes(total, n) {
            Some(end) => Some((end, nullable)),
            None => None,
        },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (has_packed && !zero_width && !needs_cells),
))]
pub(crate) fn packed_children(has_packed: bool, zero_width: bool, needs_cells: bool) -> bool {
    has_packed && !zero_width && !needs_cells
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bare && !zero_width),
))]
pub(crate) fn try_float_storage(bare: bool, zero_width: bool) -> bool {
    bare && !zero_width
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (requested && bounded),
))]
pub(crate) fn check_coefficient(requested: bool, bounded: bool) -> bool {
    requested && bounded
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bits == 32),
))]
pub(crate) fn small_time(bits: u8) -> bool {
    bits == 32
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum DecimalStorage { D32, D64, D128, D256 }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out == Some(DecimalStorage::D32)) <==> bits == 32,
        (out == Some(DecimalStorage::D64)) <==> bits == 64,
        (out == Some(DecimalStorage::D128)) <==> bits == 128,
        (out == Some(DecimalStorage::D256)) <==> bits == 256,
        out is None <==> (bits != 32 && bits != 64 && bits != 128 && bits != 256),
))]
pub(super) fn decimal_storage(bits: u16) -> Option<DecimalStorage> {
    match bits {
        32 => Some(DecimalStorage::D32),
        64 => Some(DecimalStorage::D64),
        128 => Some(DecimalStorage::D128),
        256 => Some(DecimalStorage::D256),
        _ => None,
    }
}

#[test]
fn packed_lists_require_storage_and_exclude_cell_writes() {
    assert!(packed_children(true, false, false));
    assert!(!packed_children(true, false, true));
    assert!(!packed_children(false, false, false));
    assert!(!packed_children(true, true, false));
}

#[test]
fn decimal_storage_refuses_intermediate_widths() {
    assert_eq!(decimal_storage(32), Some(DecimalStorage::D32));
    assert_eq!(decimal_storage(96), None);
    assert_eq!(decimal_storage(256), Some(DecimalStorage::D256));
}
