//! Composition laws for the replay of an attachment, the ceiling of an append, and the ends and turns that are judged once.

use crate::{scoped_head_w32_step as head, seat_w32_step as seat};
use vstd::prelude::*;

verus! {

/// A replay that takes the next decision while some are left never passes the end of the journal, and comes nearer to it.
proof fn a_replay_step_stays_in_the_journal(at: u64, ordinal: u64, end: u64)
    requires decisions::follows(at, ordinal), attachment::has_suffix(at, end),
    ensures ordinal <= end, end - ordinal < end - at,
{
}

/// The suffix of an admitted root can be counted, and it is empty exactly where the attachment opens live.
proof fn an_admitted_root_has_a_suffix(generation: u64, through: u64, stated: u64, end: u64)
    requires attachment::admissible(generation, through, stated, end),
    ensures through <= end, attachment::has_suffix(through, end) <==> end - through > 0,
{
}

/// A checkpoint at the end of the journal, under the generation after the held one, opens again without a replay.
proof fn a_checkpoint_opens_live(generation: u64, next: u64, end: u64)
    requires decisions::follows(generation, next),
    ensures attachment::admissible(next, end, end, end), !attachment::has_suffix(end, end),
{
}

/// A host whose clock is not ahead of the keepers proposes no ceiling that its own clock has passed.
proof fn a_ceiling_covers_the_local_clock(local: i64, offset: i64, margin: i64)
    requires 0 <= offset, 0 <= margin,
    ensures local <= seat::clamped(seat::clamped(local + offset) + margin) <= i64::MAX,
{
}

/// A later clock proposes no lower ceiling, also where the sums stop at the end of the range.
proof fn a_later_clock_lowers_no_ceiling(local: i64, later: i64, offset: i64, margin: i64)
    requires local <= later,
    ensures seat::clamped(seat::clamped(local + offset) + margin) <= seat::clamped(seat::clamped(later + offset) + margin),
{
}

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
