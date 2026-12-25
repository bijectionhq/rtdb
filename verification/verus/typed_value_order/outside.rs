//! What a function of `tuple_expr.rs` answers: `unkeyed` compares the bytes that `value_bytes.rs` writes of two values. Its body here never answers, and
//! the contract says only that the answer is a function of the two values. The text rule `ordered-tuple-key` holds the
//! call that the shipped function makes.

use std::cmp::Ordering;

use crate::model::Value;
use vstd::prelude::*;

verus! {

/// The order of two values of a kind that is no number and that no index holds. No law speaks of it.
pub uninterp spec fn unkeyed_order(left: Value, right: Value) -> Ordering;

#[verifier::exec_allows_no_decreases_clause]
pub fn unkeyed(left: &Value, right: &Value) -> (out: Ordering)
    ensures out == unkeyed_order(*left, *right),
{
    loop {}
}

}
