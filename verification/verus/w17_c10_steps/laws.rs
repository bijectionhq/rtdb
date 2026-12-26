//! Composition laws for the decisions used by the six production callers.

use crate::{births_step, interest_step, ipc_step, paid_step, select_step, space_step};
use vstd::prelude::*;

verus! {

/// A vector whose move is refused, and refused again for just what it needs, pays for what it paid for before.
proof fn two_refused_moves_change_no_claim(asked: int, needed: int, old: int)
    requires paid_step::tried_again(true, asked, needed),
    ensures paid_step::places_after(false, needed, paid_step::places_after(false, asked, old)) == old,
{
}

/// A second try that succeeds pays for less than the first one asked, and for all that is needed.
proof fn a_second_try_pays_for_what_is_needed(asked: int, needed: int, old: int)
    requires paid_step::tried_again(true, asked, needed),
    ensures
        paid_step::places_after(true, needed, old) == needed,
        paid_step::places_after(true, needed, old) < asked,
{
}

/// The bound for an entry of the metadata covers its key and its value as texts of their own.
proof fn an_entry_covers_its_texts(key: int, value: int)
    requires 0 <= key, 0 <= value,
    ensures ipc_step::entry_bytes(key, value) == 512 + ipc_step::text_bytes(key) + ipc_step::text_bytes(value),
{
}

/// Charges that are added one after the other come to the same in each order, also where they stop at the most that a count holds.
proof fn charges_ignore_their_order(one: int, other: int, third: int)
    requires 0 <= one, 0 <= other, 0 <= third,
    ensures
        select_step::capped(select_step::capped(one + other) + third)
            == select_step::capped(one + select_step::capped(other + third)),
{
}

/// What an interest is charged never falls when it delivers rows too, and stays within what a page of the same reader counts.
proof fn delivered_rows_never_lower_a_charge(evidence: int, rows: u64)
    requires 0 <= evidence,
    ensures
        select_step::capped(interest_step::residency(evidence, None))
            <= select_step::capped(interest_step::residency(evidence, Some(rows))),
        select_step::capped(interest_step::residency(evidence, Some(rows))) <= usize::MAX,
{
}

/// A filter, an end of a range and a binding that says nothing refuse nothing, but only a binding that is there confirms.
proof fn silence_refuses_nothing_and_confirms_nothing(said: Option<bool>)
    ensures
        interest_step::passes(said) == select_step::end_fits(said),
        interest_step::passes(said) == !births_step::disputed(said),
        births_step::confirmed(said) ==> interest_step::passes(said),
        said is None ==> interest_step::passes(said) && !births_step::confirmed(said),
{
}

/// A frame has just one kind of edges.
proof fn a_frame_measures_along_one_kind_of_edges(frame: space_step::Frame, one: space_step::Edges, other: space_step::Edges)
    requires space_step::along(frame, one), space_step::along(frame, other),
    ensures one == other,
{
}

/// Each frame gives a position without a height a meaning, and only a Cartesian one takes every height.
proof fn a_flat_position_is_measured_in_each_frame(frame: space_step::Frame)
    ensures
        space_step::measured(frame, space_step::Ordinates::Flat),
        space_step::measured(frame, space_step::Ordinates::Other) <==> frame is Cartesian,
{
}

}
