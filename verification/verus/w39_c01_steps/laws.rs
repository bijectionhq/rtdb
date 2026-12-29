//! Composition laws for the decisions of series catalogs, series checkpoints, views and series reads.

use crate::{arrow_w39_step, series_catalog_step, step, values_step, view_step};
use vstd::prelude::*;

verus! {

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
