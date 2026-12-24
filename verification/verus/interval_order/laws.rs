// A comparison of two intervals is true or refused.

use crate::{
    compared::{key_refusal, length_of, unit_of},
    interval::{Interval, day_nanos, length, one_unit, refusal},
    key::OrderKey,
    scalar_order::int_order,
    settled::settled_order,
};
use vstd::prelude::*;

verus! {

// LAW: two intervals that may be compared are of one unit and both have a length.
pub proof fn a_comparison_has_two_lengths(left: Interval, right: Interval)
    ensures refusal(left, right) is None <==> one_unit(left, right) && length(left) is Some && length(right) is Some,
{
}

// LAW: whether two intervals may be compared does not depend on which stands first.
pub proof fn a_refusal_has_no_side(left: Interval, right: Interval)
    ensures refusal(left, right) == refusal(right, left),
{
}

// LAW: a month beside days, in an interval of days and months, is never compared.
pub proof fn a_month_is_never_so_many_days(months: i32, days: i32, nanos: i64, other: Interval)
    requires months != 0,
    ensures
        refusal(Interval::MonthDayNano { months, days, nanos }, other) is Some,
        refusal(Interval::MonthDayMicro { months, days, nanos }, other) is Some,
{
}

// LAW: the place of two intervals that may be compared is the order of their lengths, so the answer is true.
pub proof fn a_compared_place_is_the_order_of_the_lengths(left: OrderKey<'_>, right: OrderKey<'_>)
    requires unit_of(left) is Some, unit_of(right) is Some, key_refusal(left, right) is None,
    ensures
        length_of(left) is Some,
        length_of(right) is Some,
        settled_order(left, right) == Some(int_order(length_of(left)->0, length_of(right)->0)),
{
}

// LAW: the keys of two intervals of one unit are refused exactly where the intervals are. So a member of a list is asked
// as the list itself would be.
pub proof fn a_key_is_refused_as_its_interval(
    left: OrderKey<'_>, right: OrderKey<'_>, a: (i32, i32, i64), b: (i32, i32, i64),
)
    requires
        unit_of(left) == Some(2int), length_of(left) == day_nanos(a.0, a.1, a.2),
        unit_of(right) == Some(2int), length_of(right) == day_nanos(b.0, b.1, b.2),
    ensures
        key_refusal(left, right) == refusal(
            Interval::MonthDayNano { months: a.0, days: a.1, nanos: a.2 },
            Interval::MonthDayNano { months: b.0, days: b.1, nanos: b.2 },
        ),
{
}

// LAW: only two intervals are ever refused.
pub proof fn only_intervals_are_refused(left: OrderKey<'_>, right: OrderKey<'_>)
    requires unit_of(left) is None || unit_of(right) is None,
    ensures key_refusal(left, right) is None, key_refusal(right, left) is None,
{
}

} // verus!
