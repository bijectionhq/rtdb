//! What `tuple_expr/unkeyed_order.rs` answers, for a proof that does not read the bytes of a value. The body here never answers,
//! and the contract says only that the answer is a function of the two values. The area `every_value_order` proves of the
//! shipped file that it is one, and which. There the premise [`well_kept`] says that the maps in a value were built by the order
//! of their names. A proof with this file does not state it.

use std::cmp::Ordering;

use crate::model::Value;
use vstd::prelude::*;

verus! {

pub open spec fn well_kept(value: Value) -> bool { true }

/// The order of two values of a kind that is no number and that no index holds. No law of these proofs speaks of it.
pub uninterp spec fn unkeyed_order(left: Value, right: Value) -> Ordering;

#[verifier::exec_allows_no_decreases_clause]
pub fn unkeyed(left: &Value, right: &Value) -> (out: Ordering)
    requires well_kept(*left), well_kept(*right),
    ensures out == unkeyed_order(*left, *right),
{
    loop {}
}

}
