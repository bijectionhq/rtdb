//! Composition laws for the fences of a pin register, the halving of a motion and the count of versions.

use crate::{float, geodesic_w29_step as geodesic, history_pin_w29_step as fence, reader_w29_step as reader};
use vstd::prelude::*;

verus! {

/// What a placement recorded once is no evidence the second time, so a replayed record changes nothing.
proof fn a_repeated_end_is_no_evidence(expires: i64)
    ensures !fence::ends_later(Some(expires), expires),
{
}

/// Every end that a fence takes lies after all the ends it had, so evidence that comes in any order leaves the last one.
proof fn a_fence_never_ends_sooner(known: i64, first: i64, second: i64)
    requires fence::ends_later(Some(known), first), fence::ends_later(Some(first), second),
    ensures fence::ends_later(Some(known), second), !fence::ends_later(Some(second), first),
{
}

/// The instant before which a rejection is recorded does not depend on which fence is asked first, and is after neither.
proof fn a_rejection_is_recorded_before_both_ends(one: i64, other: i64)
    ensures
        fence::earliest(Some(one), Some(other)) == fence::earliest(Some(other), Some(one)),
        fence::earliest(Some(one), Some(other))->Some_0 <= one,
        fence::earliest(Some(one), Some(other))->Some_0 <= other,
{
}

/// The two halves of an interval meet at its middle and keep both of its ends, so no instant between them is lost.
proof fn the_halves_cover_the_interval(bounds: (f64, f64), middle: f64)
    ensures
        geodesic::side(bounds, middle, false).0 == bounds.0,
        geodesic::side(bounds, middle, false).1 == geodesic::side(bounds, middle, true).0,
        geodesic::side(bounds, middle, true).1 == bounds.1,
{
}

/// An interval in order stays in order whichever half the search takes.
proof fn a_half_stays_in_order(bounds: (f64, f64), middle: f64, upper: bool)
    requires bounds.0.ieee_le(middle), middle.ieee_le(bounds.1),
    ensures geodesic::side(bounds, middle, upper).0.ieee_le(geodesic::side(bounds, middle, upper).1),
{
}

/// What is the same is not above, so a wave of the frequency zero is never taken for one that varies.
proof fn the_same_is_not_above(x: f64, y: f64)
    requires geodesic::same(x, y),
    ensures !float::above(x, y), !float::above(y, x),
{
}

/// The count of the versions does not depend on the order in which the pages come.
proof fn a_count_ignores_the_order_of_pages(total: u64, one: u64, other: u64)
    ensures
        reader::capped(reader::capped(total + one) + other) == reader::capped(reader::capped(total + other) + one),
{
}

}
