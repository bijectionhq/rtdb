//! Composition laws for the replay of an attachment, and the ends and turns that are judged once.

use crate::judge_w32_step as judge;
use vstd::prelude::*;

verus! {

/// A point that is over at one commit is over at every later one.
proof fn a_point_that_is_over_stays_over(end: Option<i64>, now: i64, later: i64)
    requires judge::over(end, now), now <= later,
    ensures judge::over(end, later),
{
}

}
