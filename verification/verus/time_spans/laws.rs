use crate::displaced::{past, within};
use vstd::prelude::*;

verus! {

/// TIME-SPANS-1: a displaced range cuts a window in two. Each start outside the range is read on one side of it, once.
fn a_displaced_range_cuts_a_window(lo: i64, hi: i64, mask: (i64, i64)) -> (out: (Option<(i64, i64)>, Option<(i64, i64)>))
    requires lo <= hi, mask.0 <= mask.1,
    ensures (forall|at: i64| #![trigger within(out.0, at)] #![trigger within(out.1, at)] {
        &&& (within(out.0, at) || within(out.1, at)) == (lo <= at <= hi && !within(Some(mask), at))
        &&& !(within(out.0, at) && within(out.1, at))
    }),
{
    (past(lo, hi, mask, true), past(lo, hi, mask, false))
}

}
