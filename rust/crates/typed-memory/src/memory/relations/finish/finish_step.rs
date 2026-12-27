//! What an expression, a window and a result column decide: types, numbers, slots and where a run of rows ends.
//!
//! `verification/verus/w33_c05_steps` mounts this file and `rust/crates/typed-memory` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What an operator asks of the type that its operands share, and so what it gives.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Demand {
    /// Any operands, for a truth value.
    Nothing,
    /// Operands that compare, for a truth value.
    Comparable,
    Truth,
    /// Text, for text of another case.
    Folded,
    /// Text, for its length.
    Counted,
    /// Operands of one known type, for that type.
    Same,
    Exact,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Typed {
    Truth,
    Text,
    Exact,
    /// The type of the operands.
    Same,
    Refused,
}

/// Where a column of a grouped result stands.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Slot {
    Key,
    Measure(usize),
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn met(demand: Demand, known: bool, truth: bool, text: bool, exact: bool) -> bool {
    match demand {
        Demand::Nothing => true,
        Demand::Comparable | Demand::Same => known,
        Demand::Truth => truth,
        Demand::Folded | Demand::Counted => text,
        Demand::Exact => exact,
    }
}

pub(super) open spec fn given(demand: Demand) -> Typed {
    match demand {
        Demand::Nothing | Demand::Comparable | Demand::Truth => Typed::Truth,
        Demand::Folded => Typed::Text,
        Demand::Counted | Demand::Exact => Typed::Exact,
        Demand::Same => Typed::Same,
    }
}

/// Where the run of the row at `start` ends, in rows that end at `rows`. `differs` counts the rows between it and the first
/// one that is not of its run.
pub open spec fn run_stop(rows: int, start: int, differs: Option<usize>) -> int {
    match differs {
        Some(alike) => if start + 1 + alike < rows { start + 1 + alike } else { rows },
        None => rows,
    }
}

}

/// The type of an operator over operands of one type: `known` where they have one, `truth`, `text` and `exact` where it can be that one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Refused <==> !met(demand, known, truth, text, exact),
        !(out is Refused) ==> out == given(demand),
))]
pub(super) fn typed(demand: Demand, known: bool, truth: bool, text: bool, exact: bool) -> Typed {
    match demand {
        Demand::Nothing => Typed::Truth,
        Demand::Comparable => if known { Typed::Truth } else { Typed::Refused },
        Demand::Truth => if truth { Typed::Truth } else { Typed::Refused },
        Demand::Folded => if text { Typed::Text } else { Typed::Refused },
        Demand::Counted => if text { Typed::Exact } else { Typed::Refused },
        Demand::Same => if known { Typed::Same } else { Typed::Refused },
        Demand::Exact => if exact { Typed::Exact } else { Typed::Refused },
    }
}

/// How often the bytes of its inputs an expression can hold at once. A lowercased scalar has at most three code points of at
/// most four bytes, and the input stands beside the result.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures lowercase ==> out == 1 + 3 * 4, !lowercase ==> out == 1,
))]
pub(super) fn byte_factor(lowercase: bool) -> u64 {
    if lowercase { 13 } else { 1 }
}

/// A sum as an Int64, or `None` where the range does not hold it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> i64::MIN <= sum <= i64::MAX,
        out matches Some(value) ==> value == sum,
))]
pub(super) fn int64_sum(sum: i128) -> Option<i64> {
    if sum >= i64::MIN as i128 && sum <= i64::MAX as i128 { Some(sum as i64) } else { None }
}

/// The number of a row as an Int64, or `None` where the range does not hold it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> number <= i64::MAX,
        out matches Some(value) ==> value == number,
))]
pub(super) fn int64_number(number: u64) -> Option<i64> {
    if number <= i64::MAX as u64 { Some(number as i64) } else { None }
}

/// Where the column `slot` of a group of `keys` keys stands: the keys come first, then the measures.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Key <==> slot < keys,
        out matches Slot::Measure(at) ==> at + keys == slot,
))]
pub(super) fn slot_of(slot: usize, keys: usize) -> Slot {
    if slot < keys { Slot::Key } else { Slot::Measure(slot - keys) }
}

/// The end of the run that starts at `start`. `differs` counts the rows after it up to the first of another run. A run holds its
/// first row, so a walk over runs always goes on.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == run_stop(rows as int, start as int, differs),
        out <= rows,
        start < rows ==> start < out,
))]
pub(super) fn run_end(rows: usize, start: usize, differs: Option<usize>) -> usize {
    if start >= rows {
        return rows;
    }
    let rest = rows - start - 1;
    match differs {
        Some(alike) => if alike < rest { start + 1 + alike } else { rows },
        None => rows,
    }
}

/// The dense rank of the peers after those of rank `before`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures before < u64::MAX ==> out == before + 1, out >= before,
))]
pub(super) fn next_rank(before: u64) -> u64 {
    if before < u64::MAX { before + 1 } else { before }
}
