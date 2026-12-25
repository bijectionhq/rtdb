//! Which value MIN and MAX keep: the decision every extremum accumulator makes for one more non-null value.
//!
//! An accumulator holds its candidate, or nothing before its first non-null value. A new value is compared with the
//! candidate under the one order of values (`order`, `None` when there is no candidate) and replaces it when there is
//! none, or when it is strictly below the candidate for MIN, strictly above it for MAX (`replaces`). A tie keeps the
//! earlier value. Of the two zeros -0.0 is the smaller: the order of floats says so, and GREATEST and LEAST, which compare
//! by an order where the zeros tie, add it (`by_zero`, spec `sql.allium`). NULL inputs never reach the decision: the
//! accumulators skip them, and an accumulator that saw none answers NULL.
//!
//! Lean `RTDB.Query.Aggregates` folds the same rule (`Aggregates.replaces`, `extremum`) and proves the answer is NULL
//! exactly when no input is present (`extremum_none_iff`), is one of the inputs (`extremum_mem`), and is ordered at or
//! before every input for MIN and at or after it for MAX (`extremum_least`, `extremum_greatest`). Verus area
//! `extremum` checks the code against the spec, and link area `extremum` proves the spec equal to the Lean rule.

#![allow(unexpected_cfgs)]

use crate::truth::Order;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The rule: the first value is taken, and a later one when it is strictly below (MIN) or above (MAX) the candidate.
// lean-link: extremum = RTDB.Query.Aggregates.replaces
pub open spec fn replacement(order: Option<Order>, minimum: bool) -> bool {
    match order {
        None => true,
        Some(o) => if minimum { o == Order::Less } else { o == Order::Greater },
    }
}

/// -0.0 is below every other zero, and a zero without a sign counts as 0.0. Any other pair keeps its order.
pub open spec fn zero_order(order: Order, left_negative: bool, right_negative: bool) -> Order {
    if order != Order::Equal || left_negative == right_negative { order }
    else if left_negative { Order::Less } else { Order::Greater }
}

// LAW: the rule adds no cycle among equal numbers.
pub proof fn zeros_are_transitive(a: bool, b: bool, c: bool)
    requires
        zero_order(Order::Equal, a, b) != Order::Greater,
        zero_order(Order::Equal, b, c) != Order::Greater,
    ensures
        zero_order(Order::Equal, a, c) != Order::Greater,
{
}

}

/// The order that GREATEST and LEAST read, from the order of two values and whether each is a negative zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == zero_order(order, left_negative, right_negative),
))]
pub fn by_zero(order: Order, left_negative: bool, right_negative: bool) -> Order {
    match (order, left_negative, right_negative) {
        (Order::Equal, true, false) => Order::Less,
        (Order::Equal, false, true) => Order::Greater,
        (order, _, _) => order,
    }
}

/// Whether MIN (`minimum`) or MAX replaces its candidate by a new value, given the new value's order against the
/// candidate, `None` when there is no candidate yet.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == replacement(order, minimum),
))]
pub fn replaces(order: Option<Order>, minimum: bool) -> bool {
    match order {
        None => true,
        Some(Order::Less) => minimum,
        Some(Order::Greater) => !minimum,
        Some(Order::Equal) => false,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_tie_keeps_the_candidate_and_the_first_value_is_taken() {
        assert!(replaces(None, true) && replaces(None, false));
        assert!(replaces(Some(Order::Less), true) && !replaces(Some(Order::Less), false));
        assert!(replaces(Some(Order::Greater), false) && !replaces(Some(Order::Greater), true));
        assert!(!replaces(Some(Order::Equal), true) && !replaces(Some(Order::Equal), false));
    }

    #[test]
    fn a_negative_zero_is_below_the_other_and_changes_no_other_order() {
        assert!(by_zero(Order::Equal, true, false) == Order::Less && by_zero(Order::Equal, false, true) == Order::Greater);
        assert!(by_zero(Order::Equal, true, true) == Order::Equal && by_zero(Order::Greater, true, false) == Order::Greater);
    }
}
