//! Pure decisions of the record family: number ranges, stored units, missing bounds and message levels.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The bound that a stored interval leaves out.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum MissingBound {
    Lower,
    Upper,
}

/// How a value that is a message of its own holds others.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Shape {
    /// It holds none.
    Leaf,
    /// In a list of values.
    Items,
    /// In a list of entries, each with values of its own.
    Entries,
}

#[cfg(verus_keep_ghost)]
verus! {

/// `out` is the narrower number that stands for `value`, and none where the type holds no such number.
pub(crate) open spec fn narrowed(out: Option<int>, value: int, least: int, greatest: int) -> bool {
    match out {
        Some(held) => held == value && least <= value <= greatest,
        None => value < least || greatest < value,
    }
}

pub(crate) open spec fn depth(shape: Shape) -> u32 {
    match shape {
        Shape::Leaf => 1,
        Shape::Items => 2,
        Shape::Entries => 3,
    }
}

pub(crate) open spec fn unit_code(millisecond: bool, day_code: i32, millisecond_code: i32) -> i32 {
    if millisecond { millisecond_code } else { day_code }
}

} // verus!

/// Whether a set or map holds as many members as its record listed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> held == listed,
))]
pub(crate) fn named_once(listed: usize, held: usize) -> bool {
    held == listed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures narrowed(match out { Some(held) => Some(held as int), None => None }, value as int, i8::MIN as int, i8::MAX as int),
))]
pub(crate) fn i8_of(value: i32) -> Option<i8> {
    if -128 <= value && value <= 127 { Some(value as i8) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures narrowed(match out { Some(held) => Some(held as int), None => None }, value as int, i16::MIN as int, i16::MAX as int),
))]
pub(crate) fn i16_of(value: i32) -> Option<i16> {
    if -32768 <= value && value <= 32767 { Some(value as i16) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures narrowed(match out { Some(held) => Some(held as int), None => None }, value as int, 0, u8::MAX as int),
))]
pub(crate) fn u8_of(value: u32) -> Option<u8> {
    if value <= 255 { Some(value as u8) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures narrowed(match out { Some(held) => Some(held as int), None => None }, value as int, 0, u16::MAX as int),
))]
pub(crate) fn u16_of(value: u32) -> Option<u16> {
    if value <= 65535 { Some(value as u16) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures narrowed(match out { Some(held) => Some(held as int), None => None }, value as int, 0, usize::MAX as int),
))]
pub(crate) fn index_of(value: u64) -> Option<usize> {
    if value <= usize::MAX as u64 { Some(value as usize) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == unit_code(millisecond, day_code, millisecond_code),
))]
pub(crate) fn date_code(millisecond: bool, day_code: i32, millisecond_code: i32) -> i32 {
    if millisecond { millisecond_code } else { day_code }
}

/// Whether the stored unit is the millisecond, or none for a number that names no unit of a date.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires day_code != millisecond_code,
    ensures
        out matches Some(millisecond) ==> code == unit_code(millisecond, day_code, millisecond_code),
        out is None ==> code != day_code && code != millisecond_code,
))]
pub(crate) fn date_said(code: i32, day_code: i32, millisecond_code: i32) -> Option<bool> {
    if code == day_code {
        Some(false)
    } else if code == millisecond_code {
        Some(true)
    } else {
        None
    }
}

/// Both bounds, or the first one that the record leaves out.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Ok(pair) => lower == Some(pair.0) && upper == Some(pair.1),
        Err(MissingBound::Lower) => lower is None,
        Err(MissingBound::Upper) => lower is Some && upper is None,
    },
))]
pub(crate) fn bounds(lower: Option<i64>, upper: Option<i64>) -> Result<(i64, i64), MissingBound> {
    match (lower, upper) {
        (Some(lower), Some(upper)) => Ok((lower, upper)),
        (None, _) => Err(MissingBound::Lower),
        (Some(_), None) => Err(MissingBound::Upper),
    }
}

/// The messages from a value down to the ones it holds, or to its own where it holds none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == depth(shape),
))]
pub(crate) fn levels(shape: Shape) -> u32 {
    match shape {
        Shape::Leaf => 1,
        Shape::Items => 2,
        Shape::Entries => 3,
    }
}

/// A stored fence change names a committed version.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match version {
        Some(n) => if n > 0 { Some(n) } else { None },
        None => None,
    },
))]
pub(crate) fn fence_version(version: Option<u64>) -> Option<u64> {
    match version {
        Some(0) => None,
        other => other,
    }
}

/// A refusal may report no current state. A partial state is malformed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match (current, version) {
        (None, None) => Some(None),
        (Some(value), Some(n)) => if n > 0 { Some(Some((value, n))) } else { None },
        _ => None,
    },
))]
pub(crate) fn fence_current<T>(current: Option<T>, version: Option<u64>) -> Option<Option<(T, u64)>> {
    match (current, version) {
        (None, None) => Some(None),
        (Some(value), at) => Some(Some((value, fence_version(at)?))),
        (None, Some(_)) => None,
    }
}

#[cfg(test)]
#[test]
fn fence_current_requires_both_fields_and_a_committed_version() {
    assert_eq!(fence_current::<u8>(None, None), Some(None));
    assert_eq!(fence_current::<u8>(None, Some(1)), None);
    assert_eq!(fence_current(Some(7), None), None);
    assert_eq!(fence_current(Some(7), Some(0)), None);
    for n in [1, u64::MAX] {
        assert_eq!(fence_current(Some(7), Some(n)), Some(Some((7, n))));
    }
}
