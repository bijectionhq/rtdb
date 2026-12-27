//! One interval has one result in a qualifier, whether it comes as an interval or as the text of one.
//! `rust/crates/lang/src/interval_cast.rs` reads both into days and nanoseconds and gives them to one function, which cuts the
//! nanoseconds and carries full days over (`day_carry::carried`). These laws are about that result.

use crate::cut_tick::{cut_of, Cut};
use crate::day_carry::{carry, DAY};
use vstd::prelude::*;

verus! {

/// INTERVAL-CUT-1: the cut of a negated interval is the negated cut.
pub proof fn a_sign_does_not_move_a_cut(nanos: int, tick: int)
    requires tick >= 1,
    ensures cut_of(-nanos, tick, Cut::TowardZero) == -cut_of(nanos, tick, Cut::TowardZero),
{
    assert(0int / tick * tick == 0) by (nonlinear_arith) requires tick >= 1;
}

/// INTERVAL-CUT-2: the result of a negated interval is the negated result.
pub proof fn a_sign_does_not_move_a_carry(days: int, nanos: int)
    ensures
        carry(-days, -nanos).0 == -carry(days, nanos).0,
        carry(-days, -nanos).1 == -carry(days, nanos).1,
{
}

/// INTERVAL-CUT-3: a carry keeps the length of the interval, and less than a day is left of the nanoseconds.
pub proof fn a_carry_keeps_the_length(days: int, nanos: int)
    ensures
        carry(days, nanos).0 * DAY + carry(days, nanos).1 == days * DAY + nanos,
        -DAY < carry(days, nanos).1 < DAY,
{
}

/// INTERVAL-CUT-4: two spellings of one interval, as `1 30` and `2 6` in DAY TO HOUR, have one result. The parts of a
/// spelling have one sign.
pub proof fn one_interval_has_one_result(days: int, nanos: int, others: int, rest: int)
    requires
        days * DAY + nanos == others * DAY + rest,
        days >= 0 && nanos >= 0 && others >= 0 && rest >= 0 || days <= 0 && nanos <= 0 && others <= 0 && rest <= 0,
    ensures carry(days, nanos) == carry(others, rest),
{
    a_carry_keeps_the_length(days, nanos);
    a_carry_keeps_the_length(others, rest);
}

}
