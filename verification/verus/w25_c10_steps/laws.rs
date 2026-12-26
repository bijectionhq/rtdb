//! Laws over the row counts of a join input and the heights of two numbers.

use crate::{
    join_step::{fits, stored},
    number::{Number, height, heights},
    scalar_order::{int_order, reverse_order},
};
use vstd::prelude::*;

verus! {

/// For counts that are not negative, the flushed part leaves the range only where the whole count does. So a refused
/// table is one whose rows do not fit, whichever part was added first.
proof fn a_partial_count_overflows_only_with_the_whole(total: i64, flushed: Option<i64>, live: i64)
    requires
        0 <= total, 0 <= stored(flushed), 0 <= live,
        fits(total + stored(flushed) + live),
    ensures fits(total + stored(flushed)), fits(total + live),
{
}

/// Two integers stand by their values, as the walk of two integer keys places them without a height.
proof fn integers_stand_by_value(left: i128, right: i128)
    ensures heights(height(Number::Integer(left)), height(Number::Integer(right))) == int_order(left as int, right as int),
{
}

/// The order of any two numbers, seen from the other side, is the reverse.
proof fn the_order_of_numbers_reverses(left: Number<'_, '_>, right: Number<'_, '_>)
    ensures heights(height(right), height(left)) == reverse_order(heights(height(left), height(right))),
{
}

}
