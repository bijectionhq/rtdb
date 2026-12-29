//! Signed zero comparison for values that tie in key order.

use crate::extremum::zeros_order;
use crate::truth::Order;
use crate::zeros::{Zeros, listed_from, one_shape, width};
use vstd::prelude::*;

verus! {

/// Whichever of two values is asked about first, they have one shape or they have not.
proof fn one_shape_reads_the_same_from_either_side(a: Zeros, b: Zeros, at: int)
    requires one_shape(a, b, at),
    ensures one_shape(b, a, at),
    decreases a, width(a) - at,
{
    reveal(one_shape);
    if let (Zeros::Members(x), Zeros::Members(y)) = (a, b) {
        if 0 <= at < x.len() {
            one_shape_reads_the_same_from_either_side(x[at], y[at], 0);
            one_shape_reads_the_same_from_either_side(a, b, at + 1);
        }
    }
}

/// Of two numbers that tie, the negative zero comes first.
proof fn a_negative_zero_is_below_the_other()
    ensures
        zeros_order(Order::Equal, listed_from(Zeros::Scalar(true), 0), listed_from(Zeros::Scalar(false), 0)) == Order::Less,
{
    reveal(listed_from);
    reveal_with_fuel(zeros_order, 2);
    assert(seq![true].skip(1).len() == 0);
}

}
