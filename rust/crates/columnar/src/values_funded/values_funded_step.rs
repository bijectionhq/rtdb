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

/// The end of a run as a 16-bit index. `None` where it does not fit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> end <= i16::MAX,
        out matches Some(stored) ==> stored == end,
))]
pub(crate) fn run_end16(end: usize) -> Option<i16> {
    if end <= i16::MAX as usize { Some(end as i16) } else { None }
}

/// The end of a run as a 32-bit index. `None` where it does not fit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> end <= i32::MAX,
        out matches Some(stored) ==> stored == end,
))]
pub(crate) fn run_end32(end: usize) -> Option<i32> {
    if end <= i32::MAX as usize { Some(end as i32) } else { None }
}

/// The end of a run as a 64-bit index. `None` where it does not fit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> end <= i64::MAX,
        out matches Some(stored) ==> stored == end,
))]
pub(crate) fn run_end64(end: usize) -> Option<i64> {
    if end as u64 <= i64::MAX as u64 { Some(end as i64) } else { None }
}
