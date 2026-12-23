//! What a page decides about a row is what the row path decides about that row alone.

use crate::key_order::reversed;
use crate::truth::{Definite, Order, Relation, comparison, holds, membership, negation};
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
