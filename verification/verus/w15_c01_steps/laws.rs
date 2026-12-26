//! Composition laws for the decisions used by the six production callers.

use crate::{erasure_step, footprint_step, footprint_step::Extent};
use vstd::prelude::*;

verus! {

/// Two locators reach the same part of an object whichever of them is asked first.
proof fn a_union_of_reaches_ignores_the_order(left: Extent, right: Extent)
    ensures footprint_step::joined(left, right) == footprint_step::joined(right, left),
{
}

/// The footprint of an object is the same however its locators are grouped.
proof fn a_union_of_reaches_ignores_the_grouping(one: Extent, other: Extent, last: Extent)
    ensures
        footprint_step::joined(footprint_step::joined(one, other), last)
            == footprint_step::joined(one, footprint_step::joined(other, last)),
{
}

/// No later locator takes back what an earlier one reached.
proof fn a_whole_object_stays_whole(reached: Extent, found: Extent)
    ensures
        footprint_step::joined(Extent::Whole, found) is Whole,
        footprint_step::joined(reached, found) is Untouched ==> reached is Untouched && found is Untouched,
{
}

/// A read that goes further sees each count that an earlier one saw.
proof fn a_later_read_sees_every_admitted_count(at: (i64, u64), read: (i64, u64), next: (i64, u64))
    requires erasure_step::through_coordinate(at, read), erasure_step::through_coordinate(read, next),
    ensures erasure_step::through_coordinate(at, next),
{
}

/// Of two admissions one is seen by a read at the other, and both are only where they are one coordinate.
proof fn admissions_stand_in_one_order(one: (i64, u64), other: (i64, u64))
    ensures
        erasure_step::through_coordinate(one, other) || erasure_step::through_coordinate(other, one),
        erasure_step::through_coordinate(one, other) && erasure_step::through_coordinate(other, one) ==> one == other,
{
}

/// An erase that the head closed stays closed while its closed prefix grows, and so does each one before it.
proof fn a_closed_erase_stays_closed(closed: u64, grown: u64, position: u64, earlier: u64)
    requires erasure_step::is_closed(Some(closed), position), closed <= grown, earlier <= position,
    ensures erasure_step::is_closed(Some(grown), earlier),
{
}

/// The sketches of an unreadable page are lost until they change by a clear.
proof fn only_a_clear_recovers_lost_sketches(changed: bool, cleared: bool)
    ensures
        !crate::sketch_images_step::lost(changed, true, cleared) <==> changed && cleared,
        !crate::sketch_images_step::lost(changed, false, cleared),
{
}

}
