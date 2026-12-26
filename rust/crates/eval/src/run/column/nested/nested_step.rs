//! The places of nested columns: list offsets, the picks of an interleaved list, subscripts, and which columns are read
//! without a look at each row. Verus area `w21_c07_steps`.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether the offsets of a list column of `cells` elements fit their type.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> cells <= i32::MAX))]
pub(crate) fn offsets_fit(cells: usize) -> bool {
    cells <= 0x7fff_ffff
}

/// Where the list of `row` begins when every list has `items` elements.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires row * items <= i32::MAX,
    ensures out == row * items,
))]
pub(crate) fn list_offset(row: usize, items: usize) -> i32 {
    (row * items) as i32
}

/// Whether a list expression names no element.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> items == 0))]
pub(crate) fn is_empty_list(items: usize) -> bool {
    items == 0
}

/// The item and the row whose value stands at `place` of the elements, which lie row by row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires items > 0,
    ensures out.0 == place % items, out.1 == place / items,
))]
pub(crate) fn pick_of(place: usize, items: usize) -> (usize, usize) {
    (place % items, place / items)
}

/// The place in the elements of all lists of the one at `index` of a list that begins at `start`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires start + index <= usize::MAX,
    ensures out == start + index,
))]
pub(crate) fn list_place(start: usize, index: usize) -> u64 {
    (start + index) as u64
}

/// Where a list of `width` elements begins and ends.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires start + width <= usize::MAX,
    ensures out.0 == start, out.1 == start + width,
))]
pub(crate) fn fixed_range(start: usize, width: usize) -> (usize, usize) {
    (start, start + width)
}

/// Whether a field is null in every row, because its input is a scalar that selects no payload.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> scalar && !selects))]
pub(crate) fn reads_null(scalar: bool, selects: bool) -> bool {
    scalar && !selects
}

/// Whether the children of a struct column are its fields as they lie. Below a null struct they say nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> null_count == 0))]
pub(crate) fn reads_children(null_count: usize) -> bool {
    null_count == 0
}

/// Whether a subscript takes the elements of a list as they lie.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> scalar || null || maybe_scalar))]
pub(crate) fn admits_element(scalar: bool, null: bool, maybe_scalar: bool) -> bool {
    scalar || null || maybe_scalar
}
