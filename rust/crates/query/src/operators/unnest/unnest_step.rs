//! Which elements a list row gives, and what an unnest charges for them. Verus area `w20_c08_steps`.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What an input row adds to the output.
pub enum RowOutput {
    Elements,
    Absent,
    Nothing,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn output(count: usize, outer: bool) -> RowOutput {
    if count > 0 { RowOutput::Elements } else if outer { RowOutput::Absent } else { RowOutput::Nothing }
}

}

/// What a row with `count` elements adds. An outer unnest keeps the row of an empty list.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == output(count, outer),
))]
pub(crate) fn row_output(count: usize, outer: bool) -> RowOutput {
    if count > 0 {
        RowOutput::Elements
    } else if outer {
        RowOutput::Absent
    } else {
        RowOutput::Nothing
    }
}

/// The first element and the number of elements between two offsets, or `None` where they are no span.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> 0 <= start <= end,
        out matches Some(span) ==> span.0 == start && span.1 == end - start,
))]
pub(crate) fn offset_span(start: i32, end: i32) -> Option<(usize, usize)> {
    if start < 0 || end < start { None } else { Some((start as usize, (end - start) as usize)) }
}

/// The first element of the list `row` among lists of `width` elements, if all of them lie within `total`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> row * width + width <= total,
        out matches Some(start) ==> start == row * width,
))]
pub(crate) fn fixed_start(row: usize, width: usize, total: usize) -> Option<usize> {
    match row.checked_mul(width) {
        Some(start) => if width <= total && start <= total - width { Some(start) } else { None },
        None => None,
    }
}

/// Where the elements of a row end in their array.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> start + count <= usize::MAX,
        out matches Some(end) ==> end == start + count,
))]
pub(crate) fn element_end(start: usize, count: usize) -> Option<usize> {
    if count > usize::MAX - start { None } else { Some(start + count) }
}

/// What the working state for one field of `size` bytes is charged.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> size * 8 + 512 <= usize::MAX,
        out matches Some(bytes) ==> bytes == size * 8 + 512,
))]
pub(crate) fn field_bytes(size: usize) -> Option<usize> {
    if size > (usize::MAX - 512) / 8 { None } else { Some(size * 8 + 512) }
}

/// What a table of `count` sources of `size` bytes is charged.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> count * size + 512 <= usize::MAX,
        out matches Some(bytes) ==> bytes == count * size + 512,
))]
pub(crate) fn source_bytes(count: usize, size: usize) -> Option<usize> {
    match count.checked_mul(size) {
        Some(bytes) => if bytes <= usize::MAX - 512 { Some(bytes + 512) } else { None },
        None => None,
    }
}

/// The number of the element `place` of a run that starts at `first`, counted from one, in 64 bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> first + place + 1 <= i64::MAX,
        out matches Some(ordinal) ==> ordinal == first + place + 1,
))]
pub(crate) fn wide_ordinal(first: usize, place: usize) -> Option<i64> {
    let (first, place, most) = (first as u64, place as u64, i64::MAX as u64);
    if first >= most || place >= most - first { None } else { Some((first + place + 1) as i64) }
}

/// The number of the element `place` of a list, counted from one, in 32 bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> place + 1 <= i32::MAX,
        out matches Some(ordinal) ==> ordinal == place + 1,
))]
pub(crate) fn narrow_ordinal(place: usize) -> Option<i32> {
    if place >= i32::MAX as usize { None } else { Some((place + 1) as i32) }
}

/// Whether a named leg leaves the type of a child as it is stored: it names another child, or it has that type, as it is or
/// with missing values.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (names_child ==> (same_type || same_nullable)),
))]
pub(crate) fn leg_agrees(names_child: bool, same_type: bool, same_nullable: bool) -> bool {
    !names_child || same_type || same_nullable
}
