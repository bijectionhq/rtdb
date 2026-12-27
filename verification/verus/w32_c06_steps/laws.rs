//! Composition laws for the replay of an attachment, and the ends and turns that are judged once.

use crate::{judge_w32_step as judge, scoped_head_w32_step as head};
use vstd::prelude::*;

verus! {

/// A point that is over at one commit is over at every later one.
proof fn a_point_that_is_over_stays_over(end: Option<i64>, now: i64, later: i64)
    requires judge::over(end, now), now <= later,
    ensures judge::over(end, later),
{
}

/// The length of a turn says which of the two it is.
proof fn a_turn_is_of_one_kind(length: usize, serving: usize, ending: usize)
    requires head::is_turn(length, serving, ending), serving != ending,
    ensures (length == serving) != (length == ending),
{
}

}
