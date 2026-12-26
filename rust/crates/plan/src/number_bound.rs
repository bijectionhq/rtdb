//! How many rows of each partition a test on `ROW_NUMBER()` keeps.
//!
//! The rows of a partition are numbered from 1, so a test that keeps the small numbers keeps the first rows. [`first_rows`]
//! says how many, or that the test is none of that kind. The window then keeps only those rows, and the test still runs on
//! them. Verus area `number_bound` checks the code. `WindowRowNumberLimit` reads the test.

#![allow(unexpected_cfgs)]

use crate::{binary_op::BinaryOp, physical_step::{Operand, row_number_key}};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The comparison of a test, with its operands as they are written.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Compared { Less, LessOrEqual, Greater, GreaterOrEqual }

#[cfg(verus_keep_ghost)]
verus! {

/// Whether the test is true for a row with this number. `number_first` says that the number is the left operand.
pub open spec fn keeps(test: Compared, number_first: bool, bound: int, number: int) -> bool {
    let (left, right) = if number_first { (number, bound) } else { (bound, number) };
    match test {
        Compared::Less => left < right,
        Compared::LessOrEqual => left <= right,
        Compared::Greater => left > right,
        Compared::GreaterOrEqual => left >= right,
    }
}

/// The test is true for the numbers below some number.
pub open spec fn is_upper(test: Compared, number_first: bool) -> bool {
    number_first == (test is Less || test is LessOrEqual)
}

/// Interpret an ordered comparison in its original operand order at a numbered row.
pub(crate) open spec fn passes(op: BinaryOp, left: Operand, right: Operand, numbered: u32, row: int) -> bool {
    let args = match (left, right) {
        (Operand::Column(id), Operand::Bound(n)) => Some((id, row, n as int)),
        (Operand::Bound(n), Operand::Column(id)) => Some((id, n as int, row)),
        _ => None,
    };
    match args {
        None => false,
        Some((id, a, b)) => id == numbered && match op {
            BinaryOp::Lt => a < b,
            BinaryOp::LtEq => a <= b,
            BinaryOp::Gt => a > b,
            BinaryOp::GtEq => a >= b,
            _ => false,
        },
    }
}

}

/// The number of first rows that the test keeps, or `None` where it keeps the first row not, or keeps the late rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some == (is_upper(test, number_first) && keeps(test, number_first, bound as int, 1)),
        out matches Some(count) ==> 0 < count,
        out matches Some(count) ==> forall|number: int| #[trigger] keeps(test, number_first, bound as int, number) == (number <= count),
))]
pub fn first_rows(test: Compared, number_first: bool, bound: i64) -> Option<u64> {
    let includes = match (test, number_first) {
        (Compared::LessOrEqual, true) | (Compared::GreaterOrEqual, false) => true,
        (Compared::Less, true) | (Compared::Greater, false) => false,
        _ => return None,
    };
    if includes {
        if bound >= 1 { Some(bound as u64) } else { None }
    } else if bound > 1 {
        Some((bound - 1) as u64)
    } else {
        None
    }
}

/// Only a predicate on the numbered column of a partitioned window can bound its heap.
/// A prefix fits exactly when the test excludes the first number beyond the machine's capacity.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (tested == numbered && keys > 0 && is_upper(test, number_first)
            && keeps(test, number_first, bound as int, 1)
            && !keeps(test, number_first, bound as int, usize::MAX + 1)),
        out matches Some(count) ==> 0 < count,
        out matches Some(count) ==> forall|number: int| #[trigger] keeps(test, number_first, bound as int, number) == (number <= count),
))]
pub fn partition_limit(
    tested: u32, numbered: u32, keys: usize, test: Compared, number_first: bool, bound: i64,
) -> Option<usize> {
    if tested != numbered || keys == 0 {
        return None;
    }
    match first_rows(test, number_first, bound) {
        Some(n) => if n as u128 <= usize::MAX as u128 { Some(n as usize) } else { None },
        None => None,
    }
}

/// A prefix starts at one and must end before the first unrepresentable row number.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (keys > 0 && passes(op, left, right, numbered, 1)
        && !passes(op, left, right, numbered, usize::MAX + 1)),
    out matches Some(count) ==> 0 < count,
    out matches Some(count) ==> forall|row: int|
        #[trigger] passes(op, left, right, numbered, row) == (row <= count),
))]
pub(crate) fn numbered_limit(
    op: BinaryOp, left: Operand, right: Operand, numbered: u32, keys: usize,
) -> Option<usize> {
    let test = match op {
        BinaryOp::Lt => Compared::Less,
        BinaryOp::LtEq => Compared::LessOrEqual,
        BinaryOp::Gt => Compared::Greater,
        BinaryOp::GtEq => Compared::GreaterOrEqual,
        _ => return None,
    };
    let Some((number_first, tested, bound)) = row_number_key(left, right) else { return None };
    let count = partition_limit(tested, numbered, keys, test, number_first, bound);
    #[cfg(verus_keep_ghost)]
    proof! {
        if let Some(n) = count {
            assert forall|row: int| #[trigger] passes(op, left, right, numbered, row) == (row <= n) by {
                assert(keeps(test, number_first, bound as int, row) == (row <= n));
            }
        }
    }
    count
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_reversed_strict_bound_has_the_same_last_number() {
        let column = Operand::Column(3);
        let bound = Operand::Bound(8);
        for (op, left, right, expected) in [
            (BinaryOp::Lt, column, bound, Some(7)), (BinaryOp::Gt, bound, column, Some(7)),
            (BinaryOp::LtEq, column, bound, Some(8)), (BinaryOp::GtEq, bound, column, Some(8)),
            (BinaryOp::Eq, column, bound, None), (BinaryOp::Lt, bound, column, None),
            (BinaryOp::Gt, column, bound, None), (BinaryOp::Lt, column, column, None),
        ] {
            assert_eq!(numbered_limit(op, left, right, 3, 1), expected);
            assert_eq!(numbered_limit(op, left, right, 4, 1), None);
            assert_eq!(numbered_limit(op, left, right, 3, 0), None);
        }
    }

    #[test]
    fn only_a_partitioned_number_can_bound_the_heap() {
        assert_eq!(partition_limit(7, 8, 1, Compared::Less, true, 6), None);
        assert_eq!(partition_limit(7, 7, 0, Compared::Less, true, 6), None);
        assert_eq!(partition_limit(7, 7, 1, Compared::Greater, false, 6), Some(5));
        assert_eq!(partition_limit(7, 7, 2, Compared::LessOrEqual, true, i64::MAX), usize::try_from(i64::MAX).ok());
    }

    #[test]
    fn a_test_keeps_the_first_rows_that_it_is_true_for() {
        assert_eq!(first_rows(Compared::LessOrEqual, true, 5), Some(5));
        assert_eq!(first_rows(Compared::GreaterOrEqual, false, 5), Some(5));
        assert_eq!(first_rows(Compared::Less, true, 5), Some(4));
        assert_eq!(first_rows(Compared::Greater, false, 5), Some(4));
        for (test, number_first) in [(Compared::GreaterOrEqual, true), (Compared::Greater, true), (Compared::Less, false), (Compared::LessOrEqual, false)] {
            assert_eq!(first_rows(test, number_first, 5), None, "the late rows");
        }
        assert_eq!((first_rows(Compared::LessOrEqual, true, 0), first_rows(Compared::Less, true, 1)), (None, None));
        assert_eq!((first_rows(Compared::Less, true, i64::MIN), first_rows(Compared::LessOrEqual, true, i64::MAX)), (None, Some(i64::MAX as u64)));
    }
}
