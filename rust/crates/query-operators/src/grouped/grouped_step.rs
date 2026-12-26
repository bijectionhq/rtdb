//! What a grouped aggregate reserves, which reader takes a cell, and what one input adds.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The bytes of `count` entries.
pub(super) open spec fn entries_bytes(count: int, entry: int) -> int { count * entry }

/// The count of a group after one more input. It wraps, as two's complement does.
pub(super) open spec fn count_after(count: i64) -> int {
    if count == i64::MAX { i64::MIN as int } else { count + 1 }
}

}

/// What a boolean aggregate does with one input.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Truth {
    /// The input has no value.
    Passed,
    Reduced(bool),
    /// It is a value of another type.
    Refused,
}

/// How an extremum reads one cell in place.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum InPlace {
    /// It does not. The general reader takes the cell.
    Declined,
    /// The cell is null and changes nothing.
    Null,
    Compared,
}

/// The bytes of `count` entries, or none where a `usize` does not hold them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(bytes) ==> bytes == entries_bytes(count as int, entry as int),
        out is None ==> entries_bytes(count as int, entry as int) > usize::MAX,
))]
pub(super) fn bytes_of(count: usize, entry: usize) -> Option<usize> {
    match count.checked_mul(entry) {
        Some(bytes) => Some(bytes),
        None => None,
    }
}

/// The bytes of an inventory of `held` entries with room for one more.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(bytes) ==> held < usize::MAX && bytes == entries_bytes(held + 1, entry as int),
        out is None ==> held == usize::MAX || entries_bytes(held + 1, entry as int) > usize::MAX,
))]
pub(super) fn bytes_with_one_more(held: usize, entry: usize) -> Option<usize> {
    if held == usize::MAX { None } else { bytes_of(held + 1, entry) }
}

/// How many states are added to `held` so that there are `wanted`, or none where there are enough.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> held >= wanted,
        out matches Some(more) ==> held + more == wanted && more > 0,
))]
pub(super) fn missing(held: usize, wanted: usize) -> Option<usize> {
    if held < wanted { Some(wanted - held) } else { None }
}

/// Whether the check of the first cell answers for the column: one array holds all `rows`, and no cell needs its own check.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (stored >= rows && !by_cell)))]
pub(super) fn settles_column(stored: usize, rows: usize, by_cell: bool) -> bool {
    stored >= rows && !by_cell
}

/// Whether the exact reader returns the value on the stack, so that nothing is reserved for it. `scalar` is none for a
/// column without a logical type.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (direct && scalar != Some(false))))]
pub(super) fn is_inline(direct: bool, scalar: Option<bool>) -> bool {
    direct && match scalar {
        Some(scalar) => scalar,
        None => true,
    }
}

/// How an extremum reads a cell. `alike` says whether the input is of the scalar type of the output, and is none where the
/// input is no plain scalar.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Declined <==> alike != Some(true),
        out is Null <==> alike == Some(true) && null,
        out is Compared <==> alike == Some(true) && !null,
))]
pub(super) fn in_place(alike: Option<bool>, null: bool) -> InPlace {
    match alike {
        Some(true) => if null { InPlace::Null } else { InPlace::Compared },
        Some(false) | None => InPlace::Declined,
    }
}

/// How many rows of a mapping belong to the group zero before the listed ones. `global` is none for listed groups.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        global is None ==> out == 0,
        global matches Some(rows) ==> out == rows,
))]
pub(super) fn leading_rows(global: Option<usize>) -> usize {
    match global {
        Some(rows) => rows,
        None => 0,
    }
}

/// What a boolean aggregate does with an input. `value` is none for one that is no boolean.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Passed <==> absent,
        out is Refused <==> !absent && value is None,
        !absent && value is Some ==> out == Truth::Reduced(value->0),
))]
pub(super) fn truth_of(absent: bool, value: Option<bool>) -> Truth {
    if absent {
        return Truth::Passed;
    }
    match value {
        Some(value) => Truth::Reduced(value),
        None => Truth::Refused,
    }
}

/// The count of a group after one more input.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == count_after(count)))]
pub(super) fn counted(count: i64) -> i64 {
    if count == i64::MAX { i64::MIN } else { count + 1 }
}
