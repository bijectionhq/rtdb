//! Composition laws for the decisions of submission footprints, closure evidence, restore proofs and keyed feeds.

use crate::{authentic_step, keyed_step, mask_w38_step, reach_step};
use vstd::prelude::*;

verus! {

/// Two submissions wait for each other whichever of them was made first.
proof fn meeting_has_no_side(left_all: bool, right_all: bool, shared: bool)
    ensures reach_step::meet(left_all, right_all, shared) == reach_step::meet(right_all, left_all, shared),
{
}

/// A footprint that takes the whole table in place of some rows misses no other that it met before.
proof fn a_wider_footprint_misses_nothing(left_all: bool, right_all: bool, shared: bool)
    requires reach_step::meet(left_all, right_all, shared),
    ensures reach_step::meet(true, right_all, shared), reach_step::meet(left_all, true, shared),
{
}

/// Only a predicate over one exact place that names an ID is narrowed to a row.
proof fn a_row_needs_a_place_and_an_id(single: bool, identified: bool)
    requires reach_step::reach(single, identified) is Row,
    ensures single, identified,
{
}

/// The marker tells a ledger with an opened run from one without.
proof fn a_marker_tells_whether_a_run_is_open(one: bool, other: bool)
    requires mask_w38_step::marker(one) == mask_w38_step::marker(other),
    ensures one == other,
{
}

/// No cut can be proved both by genesis and by a signed frame.
proof fn genesis_and_a_frame_never_prove_one_cut(version: u64, timed: bool)
    ensures !(authentic_step::empty(version, timed) && authentic_step::framed(version)),
{
}

/// The row ID always divides a feed, and a column does so just where its name is valid.
proof fn a_column_divides_a_feed_by_a_valid_name(valid: bool)
    ensures keyed_step::admitted(None), keyed_step::admitted(Some(valid)) == valid,
{
}

}
