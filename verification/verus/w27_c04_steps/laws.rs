//! Composition laws for the decisions used by the four production callers.

use crate::{accept_step, centroid_step, peer_protocol_step, spatial_geometry_step};
use accept_step::Total;
use centroid_step::{Support, Weighing};
use spatial_geometry_step::Layout;
use vstd::prelude::*;

verus! {

/// A length is stated by one row of four bytes, so no two lengths are taken for each other.
proof fn a_length_is_stated_in_one_way(one: Seq<u8>, other: Seq<u8>)
    requires
        one.len() == 4,
        other.len() == 4,
        peer_protocol_step::length_of(one) == peer_protocol_step::length_of(other),
    ensures one =~= other,
{
    let (high, low) = (one[0] * 256 + one[1], one[2] * 256 + one[3]);
    let (told_high, told_low) = (other[0] * 256 + other[1], other[2] * 256 + other[3]);
    assert(0 <= low < 65536 && 0 <= told_low < 65536);
    assert(high * 65536 + low == told_high * 65536 + told_low);
    assert(high == told_high && low == told_low);
    assert(one[0] == other[0] && one[1] == other[1]);
    assert(one[2] == other[2] && one[3] == other[3]);
}

/// No location is read under another layout than the one that it was written in.
proof fn a_tag_names_one_layout(one: Layout, other: Layout)
    requires spatial_geometry_step::tag_of(one) == spatial_geometry_step::tag_of(other),
    ensures one == other,
{
}

/// A reader finds the tag first, and behind it as many bytes as the two parts have.
proof fn an_encoding_begins_with_its_tag(layout: Layout, accuracy: Seq<u8>, payload: Seq<u8>)
    ensures
        spatial_geometry_step::encoded(layout, accuracy, payload)[0] == spatial_geometry_step::tag_of(layout),
        spatial_geometry_step::encoded(layout, accuracy, payload).len() == 1 + accuracy.len() + payload.len(),
{
}

/// Of the numbers with a sign, only the zero is an accuracy.
proof fn no_accuracy_is_below_zero(bits: u64)
    requires spatial_geometry_step::is_distance(bits), spatial_geometry_step::is_signed(bits),
    ensures bits == 0x8000_0000_0000_0000u64,
{
}

/// A total stands at one place of the list, so its name and its value stand at the same one.
proof fn no_two_totals_share_a_place(one: Total, other: Total)
    requires accept_step::place_of(one) == accept_step::place_of(other),
    ensures one == other,
{
}

/// Each total stands before the end of the list.
proof fn every_total_is_listed(total: Total)
    ensures 0 <= accept_step::place_of(total) < 7,
{
}

/// Two supports of one rank are the same, so the highest one does not depend on the order of the members.
proof fn a_rank_names_one_support(one: Option<Support>, other: Option<Support>)
    requires centroid_step::rank(one) == centroid_step::rank(other),
    ensures one == other,
{
}

/// The space and the kind of support name one way to weigh a piece.
proof fn no_two_weighings_agree(one: Weighing, other: Weighing)
    requires
        centroid_step::on_sphere(one) == centroid_step::on_sphere(other),
        centroid_step::along_lines(one) == centroid_step::along_lines(other),
    ensures one == other,
{
}

/// A larger count is never charged less.
proof fn more_work_is_charged_no_less(count: int, more: int)
    requires count <= more,
    ensures centroid_step::cap(count) <= centroid_step::cap(more),
{
}

}
