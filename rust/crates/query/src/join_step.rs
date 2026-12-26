//! Which side of a hash join is built, and the most rows that an input can hold.
//!
//! `verification/verus/w25_c10_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use rtdb_plan::JoinKind;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What decides whether the left side is built.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum BuildSide {
    /// The kind alone: whether it is the left side.
    Fixed(bool),
    /// The left side if it has fewer rows, and also at a tie where `level` says so.
    Fewer { level: bool },
    /// The kind builds no hash table.
    Neither,
}

/// The rows counted so far over the partitions of a table.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Rows {
    Unknown,
    TooMany,
    Total(i64),
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn fits(rows: int) -> bool { i64::MIN <= rows <= i64::MAX }

pub open spec fn stored(flushed: Option<i64>) -> int {
    match flushed { Some(rows) => rows as int, None => 0 }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Neither <==> kind is Cross,
        (out == BuildSide::Fewer { level: false }) <==> kind is Left,
        (out == BuildSide::Fewer { level: true }) <==> kind is Right,
        out == BuildSide::Fixed(true) <==> kind is Inner || kind is Full,
))]
pub(super) fn build_side(kind: JoinKind) -> BuildSide {
    match kind {
        JoinKind::Left => BuildSide::Fewer { level: false },
        JoinKind::Right => BuildSide::Fewer { level: true },
        JoinKind::Inner | JoinKind::Full => BuildSide::Fixed(true),
        JoinKind::Semi | JoinKind::Anti | JoinKind::Single => BuildSide::Fixed(false),
        JoinKind::Cross => BuildSide::Neither,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> left < right || (level && left == right),
))]
pub(super) fn left_has_fewer(level: bool, left: i64, right: i64) -> bool {
    if level { left <= right } else { left < right }
}

/// The rows of a literal relation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if fits(count as int) { Rows::Total(count as i64) } else { Rows::TooMany },
))]
pub(super) fn literal_rows(count: usize) -> Rows {
    if count as u128 > i64::MAX as u128 { Rows::TooMany } else { Rows::Total(count as i64) }
}

/// The count before the first partition. A database without one says nothing about its tables.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if partitions == 0 { Rows::Unknown } else { Rows::Total(0) },
))]
pub(super) fn before_partitions(partitions: usize) -> Rows {
    if partitions == 0 { Rows::Unknown } else { Rows::Total(0) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if fits(total + more) { Some((total + more) as i64) } else { None::<i64> },
))]
pub(super) fn added(total: i64, more: i64) -> Option<i64> {
    let sum = total as i128 + more as i128;
    if sum < i64::MIN as i128 || sum > i64::MAX as i128 { None } else { Some(sum as i64) }
}

/// The count after a partition whose catalog gives `flushed` rows, or does not know the table.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Unknown <==> flushed is None,
        out is TooMany <==> flushed is Some && !fits(total + stored(flushed)),
        out matches Rows::Total(sum) ==> sum == total + stored(flushed),
))]
pub(super) fn after_flushed(total: i64, flushed: Option<i64>) -> Rows {
    match flushed {
        None => Rows::Unknown,
        Some(rows) => match added(total, rows) {
            Some(sum) => Rows::Total(sum),
            None => Rows::TooMany,
        },
    }
}

/// The count after a partition with `flushed` and `live` rows. One that has neither says nothing about the table.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Unknown <==> flushed is None && live == 0,
        out is TooMany <==> !(flushed is None && live == 0)
            && !(fits(total + stored(flushed)) && fits(total + stored(flushed) + live)),
        out matches Rows::Total(sum) ==> sum == total + stored(flushed) + live,
))]
pub(super) fn after_partition(total: i64, flushed: Option<i64>, live: i64) -> Rows {
    if flushed.is_none() && live == 0 { return Rows::Unknown; }
    let known = match flushed { Some(rows) => rows, None => 0 };
    match added(total, known) {
        Some(sum) => after_flushed(sum, Some(live)),
        None => Rows::TooMany,
    }
}
