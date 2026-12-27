//! Composition laws for the decisions of joins, series checkpoints, views and series reads.

use crate::{arrow_w39_step, join_read_step, series_catalog_step, step, values_step, view_step};
use std::cmp::Ordering;
use vstd::prelude::*;

verus! {

/// No two relations of a join are taken for one, and only the base is none of the joined ones.
proof fn relations_are_told_apart(one: usize, other: usize)
    ensures join_read_step::joined(one) == join_read_step::joined(other) ==> one == other,
{
}

/// An order that descends twice is the one that ascends.
proof fn turning_twice_gives_the_order_back(descending: bool, order: Ordering)
    ensures join_read_step::turned(descending, join_read_step::turned(descending, order)) == order,
{
}

/// An answer that has ended does not take up a later row.
proof fn an_answer_that_ended_stays_ended(bytes: u64, later: u64, most: u64, shown: usize, limit: usize)
    requires join_read_step::full(bytes, most, shown, limit), bytes <= later,
    ensures join_read_step::full(later, most, shown, limit),
{
}

/// Once a catalog has a value, no chunk of the register follows.
proof fn no_register_chunk_follows_a_value(full: bool, values: usize)
    requires values > 0,
    ensures !series_catalog_step::in_place(full, values),
{
}

/// A later checkpoint keeps every commitment of an earlier one.
proof fn a_commitment_stays_one(origin: u64, earlier: u64, later: u64)
    requires values_step::committed(origin, earlier), earlier <= later,
    ensures values_step::committed(origin, later),
{
}

proof fn charges_add_up_in_any_order(held: int, one: int, other: int, most: int)
    requires 0 <= held <= most, 0 <= one, 0 <= other,
    ensures
        values_step::capped(values_step::capped(held + one, most) + other, most)
            == values_step::capped(values_step::capped(held + other, most) + one, most),
{
}

proof fn descending_reverses_ascending(one: i64, other: i64)
    ensures step::leads(true, one, other) == step::leads(false, other, one),
{
}

/// A view that is full stays full with more rows.
proof fn a_full_view_stays_full(rows: usize, later: usize, limit: usize)
    requires view_step::filled(rows, limit), rows <= later,
    ensures view_step::filled(later, limit),
{
}

/// What a malformed refusal says of its size changes nothing.
proof fn a_malformed_refusal_says_no_size(one: bool, other: bool)
    ensures arrow_w39_step::told_as(true, one) == arrow_w39_step::told_as(true, other),
{
}

}
