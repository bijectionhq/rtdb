//! Derived files, affine maps and awaited births.

use crate::{affine_step, awaited_births_step};
use vstd::prelude::*;

verus! {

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
