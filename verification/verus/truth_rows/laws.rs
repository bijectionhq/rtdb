//! What a page decides about a row is what the row path decides about that row alone.

use crate::key_order::reversed;
use crate::truth::{Definite, Order, Relation, admitted, comparison, holds, membership, negation, passes};
use crate::truth_rows::{Admits, TruthRows, joined_truth, present};
use crate::word_bits::{bit, needed, one_form};
use vstd::prelude::*;

verus! {

/// A comparison over words keeps exactly the rows whose operands are both there in an admitted order.
fn a_page_compares_as_its_rows(
    relation: Relation, matched: Vec<u64>, there: Option<Vec<u64>>, len: usize, orders: Ghost<Seq<Order>>,
) -> (kept: Vec<u64>)
    requires
        matched@.len() == needed(len as int),
        there matches Some(words) ==> words@.len() == needed(len as int),
        orders@.len() == len,
        forall|at: int| 0 <= at < len ==> #[trigger] bit(matched@, at) == holds(relation, orders@[at]),
    ensures
        one_form(kept@, len as int),
        forall|at: int| 0 <= at < len ==> #[trigger] bit(kept@, at)
            == (comparison(relation, if present(there, at) { Some(orders@[at]) } else { None }) == Some(true)),
{
    let rows = TruthRows::compared(matched, there, len);
    proof {
        assert forall|at: int| 0 <= at < len implies #[trigger] rows.rows()[at]
            == comparison(relation, if present(there, at) { Some(orders@[at]) } else { None }) by {
            assert(bit(matched@, at) == holds(relation, orders@[at]));
        }
    }
    rows.passing(Definite::IsTrue)
}

/// `NOT IN` keeps a row only where the row is there, no value equals it and no value of the list is null.
fn a_page_leaves_out_as_its_rows(matched: Vec<u64>, there: Option<Vec<u64>>, absent: bool, len: usize) -> (kept: Vec<u64>)
    requires
        matched@.len() == needed(len as int),
        there matches Some(words) ==> words@.len() == needed(len as int),
    ensures
        forall|at: int| 0 <= at < len ==>
            #[trigger] bit(kept@, at) == (present(there, at) && !bit(matched@, at) && !absent),
{
    let rows = TruthRows::within(matched, there, absent, len);
    proof {
        assert forall|at: int| 0 <= at < len implies (negation(#[trigger] rows.rows()[at]) == Some(true))
            == (present(there, at) && !bit(matched@, at) && !absent) by {
            assert(rows.rows()[at] == membership(absent, present(there, at), bit(matched@, at)));
        }
    }
    rows.negated().passing(Definite::IsTrue)
}

/// `IS TRUE` passes a truth exactly where a predicate keeps its row.
proof fn a_true_row_is_kept(truth: Option<bool>)
    ensures passes(Definite::IsTrue, truth) == admitted(truth),
{
    match truth {
        Some(held) => { if held { assert(truth == Some(true)); } else { assert(truth == Some(false)); } }
        None => {}
    }
}

/// One stage of a filter keeps the rows of a page whose truth is true, and no other. Lean `RTDB.Read.Answer.filtered_is_where`
/// carries it on: the stages in turn, over all groups of a scan, are the `WHERE` of their conjunction.
fn a_stage_keeps_the_rows_that_are_true(page: TruthRows) -> (kept: Vec<u64>)
    requires page.well(),
    ensures
        one_form(kept@, page.rows().len() as int),
        forall|at: int| 0 <= at < page.rows().len() ==> #[trigger] bit(kept@, at) == admitted(page.rows()[at]),
{
    let ghost rows = page.rows();
    let kept = page.passing(Definite::IsTrue);
    proof {
        assert forall|at: int| 0 <= at < rows.len() implies #[trigger] bit(kept@, at) == admitted(rows[at]) by {
            a_true_row_is_kept(rows[at]);
        }
    }
    kept
}

/// Swapping the operands of every comparison changes no answer.
proof fn a_swapped_comparison_is_the_mirrored_one(admits: Admits, mirrored: Admits, order: Order)
    requires forall|order: Order| #[trigger] mirrored.takes(order) == admits.takes(reversed(order)),
    ensures mirrored.takes(reversed(order)) == admits.takes(order),
{
    assert(reversed(reversed(order)) == order);
}

/// `NOT (a AND b)` is `NOT a OR NOT b`, unknown rows included.
proof fn negation_exchanges_the_connectives(left: Option<bool>, right: Option<bool>)
    ensures negation(joined_truth(true, left, right)) == joined_truth(false, negation(left), negation(right)),
{
}

}
