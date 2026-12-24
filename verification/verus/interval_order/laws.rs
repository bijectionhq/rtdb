// A comparison of two intervals is true or refused.

use crate::interval::{Interval, length, one_unit, refusal};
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

} // verus!
