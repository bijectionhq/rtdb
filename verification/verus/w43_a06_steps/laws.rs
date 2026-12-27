//! Registration order breaks ties only after continuity and witness validity are settled.

use crate::feeds_w43_step::{Conclusion, earliest, offer, outcome, winner};
use vstd::prelude::*;

verus! {

proof fn tied_notices_follow_registration_order(at: u64, upper: u64, first: usize, later: usize)
    requires
        at <= upper,
        first < later,
    ensures
        outcome::<(), ()>(None, None, offer(Some((at, first)), at, later, upper, true))
            == Conclusion::Notice(at, first),
        outcome::<(), ()>(None, None, offer(Some((at, later)), at, first, upper, true))
            == Conclusion::Notice(at, first),
{
}

proof fn earlier_notice_supersedes_later_version(
    old: u64, at: u64, upper: u64, first: usize, later: usize, drained: bool,
)
    requires
        at <= upper,
        drained,
        at < old,
    ensures
        outcome::<(), ()>(None, None, offer(Some((old, first)), at, later, upper, drained))
            == Conclusion::Notice(at, later),
{
}

proof fn continuity_precedes_notices<R, E>(
    marker: R, error: E, prior: Option<(u64, usize)>, at: u64, index: usize,
)
    ensures
        outcome(Some(marker), Some(error), Some(winner(prior, at, index))) == Conclusion::Restored(marker),
        outcome::<R, E>(None, Some(error), Some(winner(prior, at, index))) == Conclusion::Ended(error),
{
}

proof fn page_recheck_is_order_independent(a: Option<i64>, b: Option<i64>, c: Option<i64>)
    ensures
        earliest(earliest(a, b), c) == earliest(earliest(c, a), b),
{
}

}
