//! Composition laws for the decisions used by the production callers.

use crate::fork_w29_step::first;
use crate::observation_step::{asked, collected, followed, reached, rest, resumable, retained, short_of, stands_at, turn_after};
use vstd::prelude::*;

verus! {

/// Two charges take what one charge of their sum takes, and refuse where it refuses.
proof fn charges_add_up(remaining: usize, one: usize, other: usize)
    requires one + other <= usize::MAX,
    ensures
        (rest(remaining, one) matches Some(left) && rest(left, other) is Some) <==> rest(remaining, (one + other) as usize) is Some,
        rest(remaining, (one + other) as usize) is Some
            ==> rest(rest(remaining, one)->0, other) == rest(remaining, (one + other) as usize),
{
}

/// A question that names no id asks for no less than one that names the row.
proof fn a_whole_place_asks_for_each_named_row(same_place: bool, named: bool)
    requires asked(same_place, Some(named)),
    ensures asked(same_place, None),
{
}

/// One turn moves a tip on, whatever the ancestry of the two cuts.
proof fn a_turn_continues_its_predecessor(last: u64, last_time: u64, position: u64, time: u64, same_ancestry: bool)
    requires turn_after(last, last_time, position, time),
    ensures followed(last, last_time, position, time, position, same_ancestry),
{
}

/// Two turns in a row skip no position between them.
proof fn two_turns_leave_no_gap(first: u64, first_time: u64, next: u64, next_time: u64, last: u64, last_time: u64)
    requires turn_after(first, first_time, next, next_time), turn_after(next, next_time, last, last_time),
    ensures last == first + 2, followed(first, first_time, last, last_time, last, false),
{
}

/// A tip that follows one which follows a third follows that third.
proof fn following_is_transitive(
    one: u64, one_time: u64, two: u64, two_time: u64, three: u64, three_time: u64, minimum: u64, same: bool, again: bool,
)
    requires followed(one, one_time, two, two_time, one, same), followed(two, two_time, three, three_time, minimum, again),
    ensures followed(one, one_time, three, three_time, minimum, same && again),
{
}

/// A tip that is the head reaches the head as its target.
proof fn the_head_reaches_itself(position: u64, time: u64, head: u64, head_time: u64)
    ensures stands_at(position, time, head, head_time) <==> reached(position, time, head, head, head_time),
{
}

/// A target that an exceeded budget suggests can be asked for next.
proof fn a_suggested_target_can_be_resumed(through: u64, position: u64, target: u64, head: u64, time: u64, head_time: u64)
    requires resumable(position, target, head, time, head_time), short_of(through, position, target),
    ensures resumable(position, through, head, time, head_time),
{
}

/// A predecessor whose rows were collected has no ancestry left to compare.
proof fn a_collected_predecessor_is_not_retained(owned: bool, floor: u64, position: u64, head: u64)
    requires collected(floor, position, head),
    ensures !retained(owned, position, floor),
{
}

/// The recorded time of a birth decides over an order only where neither a filter nor an exact cut tells one.
proof fn a_told_time_hides_the_recorded_one(filtered: Option<i64>, exact: Option<i64>, one: Option<i64>, other: Option<i64>)
    requires filtered is Some || exact is Some,
    ensures first(filtered, first(exact, one)) == first(filtered, first(exact, other)),
{
}

}
