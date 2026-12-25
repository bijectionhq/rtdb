//! A page of doubles answers a comparison, and membership in a list, as each of its rows does.

use crate::cell_scan::{cells_where, double_admitted, double_taken, pairs_where, rows_where};
use crate::float_bits;
use crate::scalar_order::key_order;
use crate::truth::{Order, Relation, comparison, membership};
use crate::truth_rows::{Admits, TruthRows, covers, present};
// The names under which a call with a ghost argument reaches the three.
use crate::cell_scan::{_VERUS_VERIFIED_cells_where, _VERUS_VERIFIED_pairs_where, _VERUS_VERIFIED_rows_where};
use vstd::prelude::*;

verus! {

type RowTest = spec_fn(usize) -> bool;

/// SQL's order of two doubles, given as bits.
pub open spec fn sql_order(left: u64, right: u64) -> Order {
    key_order(float_bits::numeric_of(left), float_bits::numeric_of(right))
}

/// SQL's order of two cells, or none where the row has a null.
spec fn order_of(left: u64, right: u64, there: bool) -> Option<Order> {
    if there { Some(sql_order(left, right)) } else { None }
}

}

/// A page of doubles against a constant is, row by row, the comparison of the row.
#[verus_spec(out =>
    requires covers(there, cells@.len() as int), call_requires(pulse, ()),
    ensures out matches Ok(page) ==> {
        &&& page.rows().len() == cells@.len()
        &&& forall|at: int| 0 <= at < cells@.len() ==> #[trigger] page.rows()[at]
            == comparison(relation, order_of(cells@[at], literal, present(there, at)))
    },
)]
fn a_page_of_doubles_answers_as_its_rows<P: Fn() -> Result<(), u8>>(
    relation: Relation, cells: &[u64], literal: u64, there: Option<Vec<u64>>, pulse: P,
) -> Result<TruthRows, u8> {
    let admits = Admits::of(relation);
    let test = {
        #[verus_spec(yes => ensures yes == double_taken(admits, cell, literal))]
        |cell: u64| -> bool { double_admitted(admits, cell, literal) }
    };
    proof_with! { Ghost(|cell: u64| double_taken(admits, cell, literal)) }
    let matched = cells_where(cells, test, pulse);
    match matched {
        Ok(matched) => Ok(TruthRows::compared(matched, there, cells.len())),
        Err(refusal) => Err(refusal),
    }
}

/// Two columns of doubles side by side, where `there` marks the rows that are present in both.
#[verus_spec(out =>
    requires left@.len() == right@.len(), covers(there, left@.len() as int), call_requires(pulse, ()),
    ensures out matches Ok(page) ==> {
        &&& page.rows().len() == left@.len()
        &&& forall|at: int| 0 <= at < left@.len() ==> #[trigger] page.rows()[at]
            == comparison(relation, order_of(left@[at], right@[at], present(there, at)))
    },
)]
fn two_columns_of_doubles_answer_as_their_rows<P: Fn() -> Result<(), u8>>(
    relation: Relation, left: &[u64], right: &[u64], there: Option<Vec<u64>>, pulse: P,
) -> Result<TruthRows, u8> {
    let admits = Admits::of(relation);
    let test = {
        #[verus_spec(yes => ensures yes == double_taken(admits, a, b))]
        |a: u64, b: u64| -> bool { double_admitted(admits, a, b) }
    };
    proof_with! { Ghost(|a: u64, b: u64| double_taken(admits, a, b)) }
    let matched = pairs_where(left, right, test, pulse);
    match matched {
        Ok(matched) => Ok(TruthRows::compared(matched, there, left.len())),
        Err(refusal) => Err(refusal),
    }
}

/// `x IN (values)` of a page, where `listed` answers about a row by its number, is the membership of each row.
#[verus_spec(out =>
    with Ghost(means): Ghost<RowTest>
    requires
        covers(there, len as int), call_requires(pulse, ()),
        forall|row: usize| row < len ==> #[trigger] call_requires(listed, (row,)),
        forall|row: usize, yes: bool| #[trigger] call_ensures(listed, (row,), yes) ==> yes == means(row),
    ensures out matches Ok(page) ==> {
        &&& page.rows().len() == len
        &&& forall|at: int| 0 <= at < len ==>
            #[trigger] page.rows()[at] == membership(absent, present(there, at), means(at as usize))
    },
)]
fn a_list_answers_as_its_rows<T: Fn(usize) -> bool, P: Fn() -> Result<(), u8>>(
    len: usize, listed: T, there: Option<Vec<u64>>, absent: bool, pulse: P,
) -> Result<TruthRows, u8> {
    proof_with! { Ghost(means) }
    let matched = rows_where(len, listed, pulse);
    match matched {
        Ok(matched) => Ok(TruthRows::within(matched, there, absent, len)),
        Err(refusal) => Err(refusal),
    }
}

verus! {

/// SQL's equality of doubles: the zeros are one value, all NaNs are one, and no NaN is another value.
proof fn equality_reads_zeros_and_nans_as_one(left: u64, right: u64)
    ensures
        sql_order(0, 0x8000_0000_0000_0000) == Order::Equal,
        float_bits::nan(left) && float_bits::nan(right) ==> sql_order(left, right) == Order::Equal,
        float_bits::numeric_of(left) == float_bits::numeric_of(right) ==> sql_order(left, right) == Order::Equal,
{
    assert(!float_bits::nan(0x8000_0000_0000_0000) && !float_bits::nan(0)) by {
        assert(0x8000_0000_0000_0000u64 & 0x7fff_ffff_ffff_ffff == 0) by (bit_vector);
        assert(0u64 & 0x7fff_ffff_ffff_ffff == 0) by (bit_vector);
    }
}

}
