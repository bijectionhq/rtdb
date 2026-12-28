//! Consistency of segment selection and the two kinds of codec fallback.

use crate::lib_w42_step as tags;
use vstd::prelude::*;

verus! {

/// Only a reservation before the first position is inherited.
fn inherited_reservation(base: u64, position: Option<u64>) {
    let inherited = match position {
        Some(at) => !crate::append_step::within_segment(at, base),
        None => false,
    };
    assert(inherited <==> position is Some && position->Some_0 < base);
}
/// A single variant needs no wildcard on values but must reject every other tag byte.
proof fn one_variant_leaves_unused_tags(count: usize)
    requires count > 0, !tags::another_variant(count),
    ensures count == 1, tags::unused_byte(count),
{
}

/// Exhausting all bytes removes only the reader fallback.
proof fn all_tags_still_need_variant_fallbacks(count: usize)
    requires count <= 256, !tags::unused_byte(count),
    ensures count == 256, tags::another_variant(count),
{
}

}
