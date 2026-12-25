// What an operator relies on when a row due does not fire.
use crate::late_step::{is_logged, surely_passed};
use vstd::prelude::*;

verus! {

/// A due is never told as late before its time. `actual` is the time that has passed, where the node's clock counts at most twice as fast.
fn a_due_is_never_late_before_its_time(at: i64, counted: i64, actual: i64, deadline: i64)
    requires 0 <= at, 0 <= counted <= 1_000_000_000_000_000, at <= 1_000_000_000_000_000, actual >= at + counted / 2, actual < deadline,
{
    let now = surely_passed(at, counted);
    assert(now < deadline);
}

/// A due that stays late is told, and told again after each `again`.
fn a_due_that_stays_late_is_told_again(age: i64, last: i64, after: i64, again: i64)
    requires age >= after, age - last >= again,
{
    let first = is_logged(age, None, after, again);
    let later = is_logged(age, Some(last), after, again);
    assert(first && later);
}

}
