//! Composition laws for the decisions used by the five production callers.

use crate::{
    database_end_step::{self, CauseFacts, CauseShape},
    expiry_carries_step, flight_step, lineage_masks_step, point_settling_step,
};
use vstd::prelude::*;

verus! {

/// A record waits for the same deadline in whichever order its erases are read.
proof fn the_first_deadline_ignores_the_order_of_erases(held: Option<i64>, one: i64, other: i64)
    ensures
        lineage_masks_step::earliest(Some(lineage_masks_step::earliest(held, one)), other)
            == lineage_masks_step::earliest(Some(lineage_masks_step::earliest(held, other)), one),
{
}

/// No later erase puts off the deadline of a record.
proof fn no_erase_relaxes_a_deadline(held: i64, next: i64)
    ensures lineage_masks_step::earliest(Some(held), next) <= held,
{
}

/// An issuer that is no ancestor never comes before one that is.
proof fn an_ancestor_comes_before_a_stranger(place: usize)
    ensures lineage_masks_step::rank_of(Some(place)) <= lineage_masks_step::rank_of(None),
{
}







/// A longer body, header or buffer never lowers what a message is charged.
proof fn a_charge_grows_with_its_bytes(one: int, other: int)
    requires 0 <= one <= other, flight_step::counted(other) is Some,
    ensures
        flight_step::counted(one) is Some,
        flight_step::counted(one)->0 <= flight_step::counted(other)->0,
{
}

/// A column with a row needs more than one offset, and a column without one needs none.
proof fn a_row_has_two_offsets(rows: usize, width: usize)
    ensures
        rows == 0 ==> flight_step::offsets_bytes(rows, width) == 0,
        rows > 0 ==> flight_step::offsets_bytes(rows, width) >= 2 * width,
{
    if rows > 0 {
        assert((rows + 1) * width >= 2 * width) by (nonlinear_arith) requires rows > 0, width >= 0;
    }
}

/// A read whose system time ends later leaves no page unread that an earlier one takes.
proof fn a_later_read_takes_every_page_of_an_earlier_one(times: Option<(i64, bool)>, earlier: i64, later: i64)
    requires earlier <= later, point_settling_step::counted(times, earlier),
    ensures point_settling_step::counted(times, later),
{
}

/// A page that may hold an erase is read at every cut.
proof fn an_erase_counts_at_every_cut(from: i64, upper: i64)
    ensures point_settling_step::counted(Some((from, true)), upper),
{
}

}
