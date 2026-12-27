//! An expiry scan cannot spend its allowance twice or reopen a completed run.

use crate::answer_step::{debited, progress, scans};
use vstd::prelude::*;

verus! {

proof fn resuming_spends_work(left: usize, examined: usize, next: usize, inside: bool)
    requires
        progress(examined, inside),
        debited(left, examined) == Some(next),
    ensures
        inside,
        next < left,
        next + examined == left,
{
}

proof fn exhausted_budget_cannot_resume(examined: usize, inside: bool)
    requires debited(0, examined).is_some(),
    ensures !progress(examined, inside),
{
}

proof fn a_closed_run_stays_closed(start: usize, limit: usize, before: usize, after: usize, is_open: bool)
    requires
        start <= before <= after,
        !scans(is_open, before, start, limit),
    ensures !scans(is_open, after, start, limit),
{
}

}
