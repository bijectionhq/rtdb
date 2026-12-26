//! Composition laws for the decisions used by the six production callers.

use crate::metadata_step::LikeToken;
use vstd::prelude::*;

verus! {





/// `_` takes every character that a literal takes, and a star or the end of a pattern takes none by itself.
proof fn one_takes_what_any_literal_takes(asked: char, character: char)
    ensures
        metadata_step::takes(LikeToken::Literal(asked), character) ==> metadata_step::takes(LikeToken::One, character),
        !metadata_step::takes(LikeToken::Star, character),
        !metadata_step::takes(LikeToken::End, character),
{
}

/// No string of the union is read as a bitmask.
proof fn strings_and_bitmasks_have_their_own_child()
    ensures metadata_step::slot(true) != metadata_step::slot(false),
{
}

/// Rounding never makes the shorter of two leases the longer one.
proof fn rounding_keeps_the_order_of_spans(one: (u64, u32), other: (u64, u32))
    requires clock_step::span(one) <= clock_step::span(other),
    ensures
        clock_step::at_most_range(clock_step::span(one) / 1_000)
            <= clock_step::at_most_range(clock_step::span(other) / 1_000),
{
}

/// Of two witnesses at most one reaches further, and a third that reaches further than the second passes the first.
proof fn witnesses_have_one_order(first: Option<i64>, second: Option<i64>, third: Option<i64>)
    ensures
        !(register_step::further(first, second) && register_step::further(second, first)),
        register_step::further(first, second) && register_step::further(second, third)
            ==> register_step::further(first, third),
{
}

/// The oldest pin does not depend on the order in which the pins are read.
proof fn the_oldest_pin_ignores_the_order_of_pins(held: Option<i64>, one: i64, other: i64)
    ensures
        register_step::earliest(Some(register_step::earliest(held, one)), other)
            == register_step::earliest(Some(register_step::earliest(held, other)), one),
{
}

/// A restore that has no recorded time pins at the least one, so its pin is the oldest whatever else is held.
proof fn a_restore_without_a_time_holds_the_oldest_pin(held: Option<i64>)
    ensures register_step::earliest(held, port_step::least_or(None)) == port_step::least_or(None),
{
}

/// Masks that hold an erase hold every erase before it, and no mask holds none.
proof fn masks_hold_every_earlier_erase(masked: Option<u64>, position: u64, earlier: u64)
    requires earlier <= position,
    ensures
        walk_step::masks(masked, position) ==> walk_step::masks(masked, earlier),
        !walk_step::masks(None, position),
{
}

}
