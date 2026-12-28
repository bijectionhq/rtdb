//! Duties of a committed state.

use crate::due_w33_step;
use vstd::prelude::*;

verus! {

/// The order in which two times of one duty are found does not matter.
proof fn a_duty_ignores_the_order_of_its_times(held: Option<i64>, one: i64, other: i64)
    ensures
        due_w33_step::first_of(Some(due_w33_step::first_of(held, one)), other)
            == due_w33_step::first_of(Some(due_w33_step::first_of(held, other)), one),
{
}

/// No later finding puts a duty off.
proof fn a_duty_is_never_put_off(held: i64, due: i64)
    ensures due_w33_step::first_of(Some(held), due) <= held, due_w33_step::first_of(Some(held), due) <= due,
{
}

}
