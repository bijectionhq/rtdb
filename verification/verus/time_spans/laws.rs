// What the displaced starts of a series and the versions of a key say together.

use crate::{displaced::*, spans::*, valid_time::ValidTime};
use vstd::prelude::*;

verus! {

/// TIME-SPANS-1: a displaced range cuts a window in two. Each start outside the range is read on one side of it, once.
fn a_displaced_range_cuts_a_window(lo: i64, hi: i64, mask: (i64, i64)) -> (out: (Option<(i64, i64)>, Option<(i64, i64)>))
    requires lo <= hi, mask.0 <= mask.1,
    ensures forall|at: i64| #![trigger within(out.0, at)] #![trigger within(out.1, at)] {
        &&& (within(out.0, at) || within(out.1, at)) == (lo <= at <= hi && !within(Some(mask), at))
        &&& !(within(out.0, at) && within(out.1, at))
    },
{
    (past(lo, hi, mask, true), past(lo, hi, mask, false))
}

/// TIME-SPANS-2: where one right version leaves the rest of a left one, the next version is one to go on with.
proof fn the_next_version_fits(spans: Seq<ValidTime>, at: int, rest: i64)
    requires laid_out(spans), 0 <= at, at + 1 < spans.len(), spans[at].to == Some(rest),
    ensures lasts(spans[at + 1]), !ended(spans[at + 1], rest),
{
    assert(ends_by(spans[at], spans[at + 1]));
}

/// TIME-SPANS-3: the version in force at an instant is one of those that share it with a window from there on.
fn the_version_in_force_is_in_the_window(spans: &[ValidTime], window: ValidTime)
    requires laid_out(spans@), lasts(window),
{
    let stands = as_of(spans, window.from);
    let (first, end) = overlap(spans, window);
    if let Some(index) = stands {
        assert(touches(spans@[index as int], window));
        assert(first <= index < end);
    }
}

}
