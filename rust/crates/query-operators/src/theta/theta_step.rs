//! Which comparisons a join binds, and when a pair of rows is refused without one.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `day` is the day that holds the moment `millis`, counted from the same midnight.
pub(super) open spec fn day_holds(day: int, millis: int) -> bool {
    day * 86_400_000 <= millis < (day + 1) * 86_400_000
}

/// The two sides can be compared as one kind.
pub(super) open spec fn one_kind(left: bool, right: bool, same: bool, numbers: bool) -> bool {
    !left || !right || same || numbers
}

}

/// Where the kind of a comparison comes from.
#[derive(Clone, Copy)]
pub(super) enum Shared {
    /// Both sides are numbers, or both are null.
    Number,
    Left,
    Right,
    /// The sides have no kind in common.
    Nothing,
}

/// The side that gives the kind. `left` and `right` say whether a side has a type, `same` that the types are equal, and
/// `numbers` that both are numbers. A null has no type and takes that of the other side.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Nothing <==> !one_kind(left, right, same, numbers),
        out is Left <==> left && (!right || same),
        out is Right <==> !left && right,
))]
pub(super) fn shared_kind(left: bool, right: bool, same: bool, numbers: bool) -> Shared {
    match (left, right) {
        (false, false) => Shared::Number,
        (true, false) => Shared::Left,
        (false, true) => Shared::Right,
        (true, true) => if same { Shared::Left } else if numbers { Shared::Number } else { Shared::Nothing },
    }
}

/// Whether the join keeps residual keys: an earlier test asked for them, or this one does not compare numbers.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (!asked && number),
))]
pub(super) fn needs_residual_keys(asked: bool, number: bool) -> bool {
    asked || !number
}

/// The bytes of one test more than `held`, at `each` bytes for a test.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(bytes) => bytes == (held + 1) * each,
        None => held + 1 > usize::MAX || (held + 1) * each > usize::MAX,
    },
))]
pub(super) fn test_bytes(held: usize, each: usize) -> Option<usize> {
    let Some(count) = held.checked_add(1) else { return None };
    count.checked_mul(each)
}

/// The day of a moment in milliseconds. A moment before the epoch belongs to the day that began before it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures day_holds(out as int, millis as int),
))]
pub(super) fn day_of(millis: i64) -> i64 {
    if millis >= 0 {
        ((millis as u64) / 86_400_000) as i64
    } else {
        let before = (-(millis as i128)) as u64;
        let whole = (before / 86_400_000) as i64;
        if before % 86_400_000 == 0 { -whole } else { -whole - 1 }
    }
}

/// Whether a missing left side settles the test, so that the right side is not read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (residual && !left),
))]
pub(super) fn settled_by_left(residual: bool, left: bool) -> bool {
    residual && !left
}

/// Whether a comparison holds. One without an answer does not.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> answer == Some(true),
))]
pub(super) fn holds(answer: Option<bool>) -> bool {
    matches!(answer, Some(true))
}

/// Whether a cell reads as null: it is marked so, or its column is of nulls alone.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (!marked && !(null_column && nullable)),
))]
pub(super) fn reads_null(marked: bool, null_column: bool, nullable: bool) -> bool {
    marked || (null_column && nullable)
}

/// Whether a column may be read as counts: it has no extension type, and the kind it declares is the one compared. A column
/// that declares none may.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        extension ==> !out,
        !extension ==> (out <==> declared != Some(false)),
))]
pub(super) fn reads_counts(extension: bool, declared: Option<bool>) -> bool {
    !extension && !matches!(declared, Some(false))
}

/// Whether two timestamps count alike: in the same unit, and both with a zone or both without.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (!same_unit || zoned != other_zoned),
))]
pub(super) fn counts_alike(same_unit: bool, zoned: bool, other_zoned: bool) -> bool {
    same_unit && zoned == other_zoned
}
