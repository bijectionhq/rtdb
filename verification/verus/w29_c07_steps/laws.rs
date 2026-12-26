//! Composition laws for the decisions used by the production callers.

use crate::{encounters_w29_step, historical_cut_step};
use vstd::prelude::*;

verus! {

/// Two frames of one batch at one position have one index, so a position names its leaf.
proof fn a_position_names_one_leaf(previous_end: u64, one: u64, other: u64)
    requires historical_cut_step::placed(previous_end, one) == historical_cut_step::placed(previous_end, other),
    ensures one == other,
{
}

/// No frame of a batch stands at or before the end of the batch before it.
proof fn batches_do_not_overlap(previous_end: u64, index: u64)
    ensures historical_cut_step::placed(previous_end, index) > previous_end,
{
}

/// A cut that stands at the genesis holds nothing and has no time.
proof fn the_genesis_cut_is_empty(version: u64, timed: bool)
    requires historical_cut_step::formed(version, timed, true),
    ensures version == 0, !timed,
{
}

/// The stated time of a point tells the time itself, the least one included.
proof fn a_stated_time_loses_nothing(one: i64, other: i64)
    requires historical_cut_step::stated_time(one) == historical_cut_step::stated_time(other),
    ensures one == other,
{
}

/// A fork point at an empty version forms a cut only where it states no time.
proof fn an_empty_fork_point_has_no_time(time: i64)
    requires historical_cut_step::formed(0, historical_cut_step::stated_time(time) is Some, false),
    ensures time == i64::MIN,
{
}

/// The ends of a motion are in its cuts already, and no meridian adds them again.
proof fn the_ends_of_a_motion_are_not_cut_again()
    ensures !encounters_w29_step::inside(0.0f64), !encounters_w29_step::inside(1.0f64),
{
}

/// A larger count never reserves less.
proof fn a_reservation_keeps_the_order(one: int, other: int)
    requires one <= other,
    ensures encounters_w29_step::capped(one) <= encounters_w29_step::capped(other) <= usize::MAX,
{
}

/// A search that can select no pair still pays for the marks of all its motions.
proof fn a_search_without_pairs_pays_for_its_marks(marks: int)
    requires 0 <= marks,
    ensures
        encounters_w29_step::capped(encounters_w29_step::capped(0) + encounters_w29_step::capped(marks))
            == encounters_w29_step::capped(marks),
{
}

}
