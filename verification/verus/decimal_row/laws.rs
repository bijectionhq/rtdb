//! The scale of the table and the scale of the computation are one.

use crate::decimal_row::{Exact, finer};
use crate::decimal_shape::{DecimalOp, digits_of};
use vstd::prelude::*;

verus! {

/// At the scale that the table gives, no operator refuses for its scale: a sum loses no digit of an operand and has one of
/// them at its own scale, and a product has the scale at which it is exact.
proof fn the_scale_of_the_table_fits(left: Exact, right: Exact)
    ensures
        digits_of(DecimalOp::Sum, left.scale as int, right.scale as int) == finer(left, right),
        finer(left, right) >= left.scale && finer(left, right) >= right.scale,
        finer(left, right) == left.scale || finer(left, right) == right.scale,
        digits_of(DecimalOp::Product, left.scale as int, right.scale as int) == left.scale + right.scale,
{
}

}
