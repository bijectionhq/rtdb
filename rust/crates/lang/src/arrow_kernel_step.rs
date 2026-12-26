//! Arrow constant admission, signed widening and primitive row traversal.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn available(row: usize, len: usize) -> bool { row < len }

pub open spec fn readable(row: usize, null: bool) -> Option<usize> {
    if null { None } else { Some(row) }
}

pub open spec fn widened(value: Option<i32>) -> Option<i64> {
    match value { Some(n) => Some(n as i64), None => None }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match converted {
        None => Some(None),
        Some(result) => match result { None => None, Some(value) => Some(Some(value)) },
    },
))]
pub(crate) fn constant_result<T>(converted: Option<Option<T>>) -> Option<Option<T>> {
    match converted {
        None => Some(None),
        Some(None) => None,
        Some(Some(value)) => Some(Some(value)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == readable(row, null),
))]
pub(crate) fn array_row(row: usize, null: bool) -> Option<usize> {
    if !null { Some(row) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match candidate {
        Some(found) => out == Ok::<T, U>(found),
        None => out == Err::<T, U>(operand),
    },
))]
pub(crate) fn prefer_input<T, U>(candidate: Option<T>, operand: U) -> Result<T, U> {
    match candidate {
        Some(found) => Ok(found),
        None => Err(operand),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> available(row, len),
))]
pub(crate) fn has_row(row: usize, len: usize) -> bool {
    row < len
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> available(row, len),
        out matches Some(pair) ==> pair.0 == row && pair.1 == row + 1 && pair.1 <= len,
))]
pub(crate) fn take_row(row: usize, len: usize) -> Option<(usize, usize)> {
    if has_row(row, len) { Some((row, row + 1)) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match value { Some(n) => Some(n as i64), None => None },
))]
pub(crate) fn widen_i8(value: Option<i8>) -> Option<i64> {
    match value {
        Some(i8_value) => Some(i8_value as i64),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match value { Some(n) => Some(n as i64), None => None },
))]
pub(crate) fn widen_i16(value: Option<i16>) -> Option<i64> {
    match value {
        Some(i16_value) => Some(i16_value as i64),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == widened(value),
))]
pub(crate) fn widen_i32(value: Option<i32>) -> Option<i64> {
    match value {
        Some(i32_value) => Some(i32_value as i64),
        None => None,
    }
}
