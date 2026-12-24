//! What two functions of `tuple_expr.rs` answer. Their bodies are not proved here: `compare_decimals` writes a coefficient
//! as text where it leaves `i128`, and `unkeyed` is the derived order of `Value`. These bodies never answer, so the
//! contracts assume nothing. That the shipped functions keep them is read: the text rule `ordered-tuple-key` holds the
//! two calls, and the area `decimal_order` proves the functions that `compare_decimals` calls.

use std::cmp::Ordering;

use crate::{alike::told, decimal_order::decimal_order, model::Value};
use vstd::prelude::*;

verus! {

#[verifier::exec_allows_no_decreases_clause]
pub fn compare_decimals(left: i128, left_scale: u8, right: i128, right_scale: u8) -> (out: Ordering)
    ensures out == told(decimal_order(left as int, left_scale as int, right as int, right_scale as int)),
{
    loop {}
}

/// The order of two values of a kind that is no number and that no index holds. No law speaks of it.
pub uninterp spec fn unkeyed_order(left: Value, right: Value) -> Ordering;

#[verifier::exec_allows_no_decreases_clause]
pub fn unkeyed(left: &Value, right: &Value) -> (out: Ordering)
    ensures out == unkeyed_order(*left, *right),
{
    loop {}
}

}
