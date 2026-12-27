//! Composition laws for the decisions used by the six production callers.

use crate::{node_step, record_payload_step, window_step, work_step};
use vstd::prelude::*;

verus! {

/// A keyring that has room is one record nearer to its end after each record, and never past it.
proof fn a_keyring_never_seals_more_than_it_may(assigned: u16, most: u16)
    requires most > 0,
    ensures 1 <= record_payload_step::sealed_with(assigned, most) <= most,
{
}

/// A longer block needs a longer payload, so the room for the largest block holds each smaller one.
proof fn the_room_for_the_largest_block_holds_each_other(block: int, largest: int)
    requires block <= largest,
    ensures record_payload_step::framed(block) <= record_payload_step::framed(largest),
{
}

/// An older probe never states a smaller age.
proof fn an_older_probe_states_no_smaller_age(young: u128, old: u128)
    requires young <= old,
    ensures node_step::millis_up(young) <= node_step::millis_up(old),
{
}

/// The cover of a read does not depend on the order of its stamps.
proof fn a_cover_ignores_the_order_of_its_stamps(cover: Option<u64>, one: Option<u64>, other: Option<u64>)
    ensures
        work_step::later_stamp(work_step::later_stamp(cover, one), other)
            == work_step::later_stamp(work_step::later_stamp(cover, other), one),
{
}

/// A counter that stays at the last number does not depend on the order of its parts.
proof fn a_counter_ignores_the_order_of_its_parts(total: u64, one: u64, other: u64)
    ensures
        work_step::at_most_all(work_step::at_most_all(total + one) + other)
            == work_step::at_most_all(work_step::at_most_all(total + other) + one),
{
}

/// Rows that all have a number leave a number for each of their first rows.
proof fn each_part_of_numbered_rows_is_numbered(rows: int, part: int)
    requires window_step::numbered(rows), part <= rows,
    ensures window_step::numbered(part),
{
}
}
