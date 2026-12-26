//! Which arrays a list of scalars holds, what its type says of them and which cells are judged. Verus area `w20_c08_steps`.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How the elements of a list are read.
pub enum Leaf<S> {
    Scalar(S),
    Number,
    Other,
}

/// What the elements of a list have in common.
pub enum Observed {
    Empty,
    AllNull,
    SomeNull,
    NoNull,
}

/// The arrays whose local times are judged.
pub enum JudgedRows {
    Own,
    Legs,
    Nothing,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn leaf<S>(scalar: Option<S>, nested: bool, numeric: bool) -> Leaf<S> {
    match scalar {
        Some(scalar) => Leaf::Scalar(scalar),
        None => if !nested && numeric { Leaf::Number } else { Leaf::Other },
    }
}

pub open spec fn seen(len: usize, nulls: usize) -> Observed {
    if len == 0 {
        Observed::Empty
    } else if nulls == len {
        Observed::AllNull
    } else if nulls == 0 {
        Observed::NoNull
    } else {
        Observed::SomeNull
    }
}

pub open spec fn judged(own: bool, legs: bool) -> JudgedRows {
    if own { JudgedRows::Own } else if legs { JudgedRows::Legs } else { JudgedRows::Nothing }
}

pub open spec fn is_day(ticks: i64) -> bool { i32::MIN <= ticks <= i32::MAX }

}

/// Whether this storage holds a list: its array has the type of its field, and its elements are of one scalar type or a plain
/// mixture.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_type && (scalar || mixed)),
))]
pub(crate) fn takes_storage(same_type: bool, scalar: bool, mixed: bool) -> bool {
    same_type && (scalar || mixed)
}

/// Whether a dense union is a plain mixture: no extension gives it another meaning, and every leg has a reader.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!extended && readable_legs),
))]
pub(crate) fn plain_mixture(extended: bool, readable_legs: bool) -> bool {
    !extended && readable_legs
}

/// How an element is read. A scalar type goes before the numbers, and a nested number has no reader here.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == leaf(scalar, nested, numeric),
))]
pub(crate) fn leaf_storage<S>(scalar: Option<S>, nested: bool, numeric: bool) -> Leaf<S> {
    match scalar {
        Some(scalar) => Leaf::Scalar(scalar),
        None => if !nested && numeric { Leaf::Number } else { Leaf::Other },
    }
}

/// What `nulls` missing values among `len` elements say of the type of the list.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == seen(len, nulls),
))]
pub(crate) fn observed(len: usize, nulls: usize) -> Observed {
    if len == 0 {
        Observed::Empty
    } else if nulls == len {
        Observed::AllNull
    } else if nulls == 0 {
        Observed::NoNull
    } else {
        Observed::SomeNull
    }
}

/// Whether a cell is lent as plain text or bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_type && !extended && valid),
))]
pub(crate) fn lends_cell(same_type: bool, extended: bool, valid: bool) -> bool {
    same_type && !extended && valid
}

/// The end of the span that holds `row` alone.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        row < usize::MAX ==> out == row + 1,
        row == usize::MAX ==> out == row,
))]
pub(crate) fn row_end(row: usize) -> usize {
    if row < usize::MAX { row + 1 } else { row }
}

/// The day that a date of 32 bits was widened from.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> is_day(ticks),
        out matches Some(day) ==> day == ticks,
))]
pub(crate) fn day_number(ticks: i64) -> Option<i32> {
    if i32::MIN as i64 <= ticks && ticks <= i32::MAX as i64 { Some(ticks as i32) } else { None }
}

/// Which arrays may hold a local time outside the calendar.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == judged(own, legs),
))]
pub(crate) fn judged_rows(own: bool, legs: bool) -> JudgedRows {
    if own {
        JudgedRows::Own
    } else if legs {
        JudgedRows::Legs
    } else {
        JudgedRows::Nothing
    }
}

/// A missing value has no time to judge.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (naive_seconds && valid),
))]
pub(crate) fn judges_row(naive_seconds: bool, valid: bool) -> bool {
    naive_seconds && valid
}
