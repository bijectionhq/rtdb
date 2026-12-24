// What an operator's order does to a member account.
use crate::account_state_step::{ordered, Ordered};
use vstd::prelude::*;

verus! {

/// A request without a state, or with one that this build does not know, changes no account.
pub fn an_unsaid_state_orders_nothing(state: i32)
    requires state != 1, state != 2,
{
    let out = ordered(state);
    assert(!(out matches Some(Ordered::Open)) && !(out matches Some(Ordered::Closed)));
    assert(out is None);
}

/// No two numbers on the wire order the same state.
pub fn one_number_orders_one_state(a: i32, b: i32) {
    let left = ordered(a);
    let right = ordered(b);
    assert(left matches Some(order) ==> order is Open || order is Closed);
    assert(left is Some && left == right ==> a == b);
}

}
