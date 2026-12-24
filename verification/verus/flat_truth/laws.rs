//! A row, a page of rows and the bounds of a page give a comparison one meaning.

use crate::flat_scan::{integers_against, integers_beside, taken};
use crate::flat_truth::{self, Flat, alike, compares, placed};
use crate::key_bound::{admits, an_accepted_value_keeps_its_page, encloses};
use crate::truth::{Relation, holds, negation};
use crate::truth_rows::{Admits, TruthRows, covers, present};
use crate::word_bits::bit;
use vstd::prelude::*;

verus! {

/// The cell of a row, or none where the row is null.
spec fn cell(cells: Seq<i64>, there: Option<Vec<u64>>, at: int) -> Option<Flat> {
    if present(there, at) { Some(Flat::Integer(cells[at] as int)) } else { None }
}

/// A page of integers against a constant is, row by row, the comparison of the row.
fn a_page_of_integers_answers_as_its_rows<P: Fn() -> Result<(), u8>>(
    relation: Relation, cells: &[i64], literal: i64, there: Option<Vec<u64>>, pulse: P,
) -> (out: Result<TruthRows, u8>)
    requires covers(there, cells@.len() as int), call_requires(pulse, ()),
    ensures out matches Ok(page) ==> {
        &&& page.rows().len() == cells@.len()
        &&& forall|at: int| 0 <= at < cells@.len() ==> #[trigger] page.rows()[at]
            == compares(relation, cell(cells@, there, at), Some(Flat::Integer(literal as int)))
    },
{
    let taking = Admits::of(relation);
    match integers_against(cells, literal, taking, pulse) {
        Ok(matched) => {
            let page = TruthRows::compared(matched, there, cells.len());
            proof {
                assert forall|at: int| 0 <= at < cells@.len() implies #[trigger] page.rows()[at]
                    == compares(relation, cell(cells@, there, at), Some(Flat::Integer(literal as int))) by {
                    let order = placed(Flat::Integer(cells@[at] as int), Flat::Integer(literal as int));
                    assert(bit(matched@, at) == taken(taking, cells@[at], literal));
                    assert(taking.takes(order) == holds(relation, order));
                }
            }
            Ok(page)
        }
        Err(refusal) => Err(refusal),
    }
}

/// Two columns side by side, where `there` marks the rows that are present in both.
fn two_columns_answer_as_their_rows<P: Fn() -> Result<(), u8>>(
    relation: Relation, left: &[i64], right: &[i64], there: Option<Vec<u64>>, pulse: P,
) -> (out: Result<TruthRows, u8>)
    requires
        left@.len() == right@.len(), covers(there, left@.len() as int), call_requires(pulse, ()),
    ensures out matches Ok(page) ==> {
        &&& page.rows().len() == left@.len()
        &&& forall|at: int| 0 <= at < left@.len() ==> #[trigger] page.rows()[at]
            == compares(relation, cell(left@, there, at), cell(right@, there, at))
    },
{
    let taking = Admits::of(relation);
    match integers_beside(left, right, taking, pulse) {
        Ok(matched) => {
            let page = TruthRows::compared(matched, there, left.len());
            proof {
                assert forall|at: int| 0 <= at < left@.len() implies #[trigger] page.rows()[at]
                    == compares(relation, cell(left@, there, at), cell(right@, there, at)) by {
                    let order = placed(Flat::Integer(left@[at] as int), Flat::Integer(right@[at] as int));
                    assert(bit(matched@, at) == taken(taking, left@[at], right@[at]));
                    assert(taking.takes(order) == holds(relation, order));
                }
            }
            Ok(page)
        }
        Err(refusal) => Err(refusal),
    }
}

/// A page whose bounds are not admitted holds no text for which the comparison is true, so it is skipped rightly.
proof fn a_skipped_page_holds_no_answer(bounds: (Seq<u8>, Seq<u8>), relation: Relation, value: Seq<u8>, named: Seq<u8>)
    requires
        encloses(bounds, value),
        compares(relation, Some(Flat::Text(value)), Some(Flat::Text(named))) == Some(true),
    ensures admits(bounds, relation, named),
{
    an_accepted_value_keeps_its_page(bounds, relation, value, named);
}

/// A constant on the left is read as the mirrored comparison with the constant on the right, by a page test too.
fn a_constant_on_the_left_mirrors(relation: Relation, left: Ghost<Option<Flat>>, right: Ghost<Option<Flat>>) -> (out: Relation)
    requires left@ matches Some(l) ==> (right@ matches Some(r) ==> alike(l, r)),
    ensures compares(out, right@, left@) == compares(relation, left@, right@),
{
    let out = flat_truth::mirrored(relation);
    proof { flat_truth::a_swapped_comparison_is_mirrored(relation, out, left@, right@); }
    out
}

/// `x < ALL (q)` asks whether `x >= y` is ever true, and a null keeps both unknown.
fn a_negated_comparison_is_the_negation(relation: Relation, left: Ghost<Option<Flat>>, right: Ghost<Option<Flat>>) -> (out: Relation)
    ensures compares(out, left@, right@) == negation(compares(relation, left@, right@)),
{
    let out = flat_truth::negated(relation);
    proof { flat_truth::a_failed_comparison_is_the_negated_one(relation, out, left@, right@); }
    out
}

}
