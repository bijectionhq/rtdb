//! Composition laws for the decisions used by the four production callers.

use crate::{affine_step, awaited_births_step, points_step};
use vstd::prelude::*;

verus! {

/// Opening bucket `next` changes the bucket of the keys whose slot it is, and of no other.
proof fn a_split_moves_only_the_keys_of_the_new_slot(slot: int, next: int, half: int)
    requires 0 <= slot < 2 * half, half <= next < 2 * half,
    ensures
        points_step::home(slot, next + 1, half)
            == if slot == next { next } else { points_step::home(slot, next, half) },
{
}

/// The keys of the new slot were in the one bucket that the split reads.
proof fn a_split_reads_the_former_bucket(next: int, half: int)
    requires 0 < half <= next,
    ensures points_step::home(next, next, half) + half == next,
{
}

/// A position that is joined and parted again has its ordinates in their old places.
proof fn a_joined_position_parts_again<T>(point: Seq<T>, height: T)
    requires point.len() == 2,
    ensures
        affine_step::xyz(point, height).take(2) == point,
        affine_step::xyz(point, height)[2] == height,
{
    assert(affine_step::xyz(point, height).take(2) =~= point);
}

/// A larger value never reserves less.
proof fn a_reservation_grows_with_its_value(one: int, other: int)
    requires one <= other,
    ensures affine_step::capped(one) <= affine_step::capped(other),
{
}

/// The age has a unit of its own, so no gauge can stand for the other.
proof fn the_two_gauges_have_two_units(one: awaited_births_step::Gauge, other: awaited_births_step::Gauge)
    ensures awaited_births_step::parts(one) == awaited_births_step::parts(other) ==> one == other,
{
}

}
