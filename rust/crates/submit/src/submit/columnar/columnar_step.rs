//! The rules of a submitted Arrow batch: its rows, its system columns, and the widths and scales that its types may have.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs, dead_code)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// A sum of rows, where it fits.
pub open spec fn summed(out: Option<usize>, sum: int) -> bool {
    match out {
        Some(out) => out == sum,
        None => sum > usize::MAX,
    }
}
}

/// The rows of a stream after a batch of `rows`, and `None` where their number passes `usize`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures summed(out, total + rows)))]
pub(super) fn rows_after(total: usize, rows: usize) -> Option<usize> {
    if rows <= usize::MAX - total { Some(total + rows) } else { None }
}

/// The end of the range that holds `row` alone.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures summed(out, row + 1)))]
pub(super) fn next_row(row: usize) -> Option<usize> {
    if row < usize::MAX { Some(row + 1) } else { None }
}

/// The rows of a stream, by the offsets of its batches: the last one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures offsets@.len() == 0 ==> out == 0, offsets@.len() > 0 ==> out == offsets@[offsets@.len() - 1],
))]
pub(super) fn rows_held(offsets: &[usize]) -> usize {
    if offsets.is_empty() { 0 } else { offsets[offsets.len() - 1] }
}

/// The place of a system column that every row needs. A stream without a batch has no row to miss it, and reads none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        found is Some ==> out == found,
        found is None ==> out == if has_batches { None } else { Some(0usize) },
))]
pub(super) fn needed_column(found: Option<usize>, has_batches: bool) -> Option<usize> {
    match found {
        Some(column) => Some(column),
        None => if has_batches { None } else { Some(0) },
    }
}

/// Whether every row has its id and its place, by the nulls of the two columns.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> ids == 0))]
pub(super) fn keys_whole(ids: usize) -> bool {
    ids == 0
}

/// Whether a batch states a valid time, by either bound.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (from is None && to is None)))]
pub(super) fn states_valid_time(from: Option<usize>, to: Option<usize>) -> bool {
    match (from, to) {
        (None, None) => false,
        (Some(_), _) | (None, Some(_)) => true,
    }
}

/// Whether a column has no value whose type could be wrong.
#[cfg_attr(verus_keep_ghost, verus_spec(out => requires nulls <= length, ensures !out <==> nulls < length))]
pub(super) fn all_null(nulls: usize, length: usize) -> bool {
    nulls == length
}

/// Whether an array has a row at `index`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> index + 1 <= length))]
pub(super) fn present(index: usize, length: usize) -> bool {
    index < length
}

/// Whether a struct may lack a member. Only a nullable one may be null.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (null ==> nullable)))]
pub(super) fn member_admitted(nullable: bool, null: bool) -> bool {
    nullable || !null
}

/// Whether the vectors of an Arrow column have the declared width.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> width == dims as int))]
pub(super) fn width_agrees(width: i32, dims: u16) -> bool {
    width == dims as i32
}

/// The width of a vector column, and `None` where no vector is so wide.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(dims) ==> dims as int == width,
        out is None <==> (width < 0 || width > u16::MAX),
))]
pub(super) fn vector_dims(width: i32) -> Option<u16> {
    if 0 <= width && width <= 65535 { Some(width as u16) } else { None }
}

/// The scale of a decimal column, and `None` where it is negative.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(digits) ==> digits as int == scale,
        out is None <==> scale < 0,
))]
pub(super) fn decimal_scale(scale: i8) -> Option<u32> {
    if scale >= 0 { Some(scale as u32) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    from is None ==> out == i64::MIN,
    from matches Some(at) ==> out == at,
))]
pub(super) fn valid_start(from: Option<i64>) -> i64 {
    match from { None => i64::MIN, Some(at) => at }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    result matches Ok(value) ==> out == Some(value),
    result is Err ==> out is None,
))]
pub(super) fn charge_input<T, E>(result: Result<T, E>) -> Option<T> {
    match result { Ok(value) => Some(value), Err(_) => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> !null && !admitted,
    out == Some(true) <==> !null && admitted,
    out == Some(false) <==> null,
))]
pub(super) fn include_value(null: bool, admitted: bool) -> Option<bool> {
    if null { Some(false) } else if admitted { Some(true) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (member matches Some((_, false))),
    out matches Some(value) ==> member == Some((value, false)),
))]
pub(super) fn charge_member<T>(member: Option<(T, bool)>) -> Option<T> {
    match member {
        Some((col, false)) => Some(col),
        Some((_, true)) | None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> rows > 0,
))]
pub(super) fn checks_values(rows: usize) -> bool {
    rows != 0
}
