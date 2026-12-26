//! Composition laws for the decisions used by the six production callers.

use crate::{bucket_step, cells_step, decision_step, instant_step, wire_ipc_step};
use vstd::prelude::*;

verus! {

/// M59: zero names a staged row. Every other position survives decoding and encoding.
fn origin_word_round_trip(position: u64) -> (word: u64)
    ensures word == position,
{
    let decoded = wire_ipc_step::committed_at(position);
    wire_ipc_step::origin_word(decoded)
}

/// M59: characterize the sentinel collision even on noncanonical inputs.
fn origin_round_trip(origin: Option<u64>, names_database: bool) -> (out: (Option<u64>, bool))
    ensures
        out.0 == origin <==> origin != Some(0u64),
        out.0 != Some(0u64),
        out.1 <==> (!names_database || out.0 is Some),
{
    let word = wire_ipc_step::origin_word(origin);
    (wire_ipc_step::committed_at(word), wire_ipc_step::origin_agrees(word, names_database))
}

/// Two columns cost an overlay the same whichever is counted first, also at the end of the count.
proof fn the_order_of_columns_changes_no_charge(held: nat, one: nat, other: nat)
    ensures
        wire_ipc_step::capped(wire_ipc_step::capped((held + one) as int) + other)
            == wire_ipc_step::capped(wire_ipc_step::capped((held + other) as int) + one),
{
}

/// A column never takes a charge back, so an overlay above its limit stays above it.
proof fn another_column_never_lowers_a_charge(held: nat, more: nat)
    requires held <= usize::MAX,
    ensures held <= wire_ipc_step::capped((held + more) as int),
{
}

/// A rank that a window admits is admitted by every wider one.
proof fn a_wider_window_keeps_every_rank(rank: Option<u32>, same_table: bool, window: u32, wider: u32)
    requires window <= wider, wire_ipc_step::ranked_within(rank, same_table, window),
    ensures wire_ipc_step::ranked_within(rank, same_table, wider),
{
}

/// An instant is the span that ends at the next one.
proof fn an_instant_is_a_span_of_one(only: i64, at: i64)
    requires only < i64::MAX,
    ensures
        instant_step::keeps(instant_step::Kept::Instant(only), at)
            == instant_step::keeps(instant_step::Kept::Span(only, Some((only + 1) as i64)), at),
{
}

/// Two spans that meet hold each instant of the whole, and none twice.
proof fn a_cut_span_loses_no_instant(from: i64, cut: i64, to: Option<i64>, at: i64)
    requires from <= cut, to matches Some(end) ==> cut <= end,
    ensures
        instant_step::in_span(from, to, at)
            == (instant_step::in_span(from, Some(cut), at) || instant_step::in_span(cut, to, at)),
        !(instant_step::in_span(from, Some(cut), at) && instant_step::in_span(cut, to, at)),
{
}

/// Only the word of a filter keeps a place out.
proof fn a_filter_alone_keeps_a_place_out(admitted: bool)
    ensures decision_step::selected(None), decision_step::selected(Some(admitted)) == admitted,
{
}

/// The three components of a direction are the depth, u and v of its face, each at one axis.
proof fn a_face_uses_each_axis_once(face: u8)
    ensures
        0 <= cells_step::depth_axis(face) < 3, 0 <= cells_step::u_axis(face) < 3, 0 <= cells_step::v_axis(face) < 3,
        cells_step::u_axis(face) != cells_step::v_axis(face),
        cells_step::u_axis(face) != cells_step::depth_axis(face),
        cells_step::v_axis(face) != cells_step::depth_axis(face),
{
}

/// The sign that `part_along` gives u or v goes away again when the component is divided by that of the face's axis, which is
/// what `face_sides` reads.
proof fn a_coordinate_reads_back_with_its_sign(face: u8, axis: int)
    ensures
        ((cells_step::turned(face, axis) != cells_step::looks_back(face)) != cells_step::looks_back(face))
            == cells_step::turned(face, axis),
{
}

/// Opposite faces have the same axes, and u and v change places.
proof fn opposite_faces_exchange_their_sides(face: u8)
    requires face < 3,
    ensures
        cells_step::depth_axis((face + 3) as u8) == cells_step::depth_axis(face),
        cells_step::u_axis((face + 3) as u8) == cells_step::v_axis(face),
        cells_step::v_axis((face + 3) as u8) == cells_step::u_axis(face),
{
}

/// A side of a cell joins two corners that differ in one coordinate alone, so it is a line of constant s or t.
proof fn a_side_changes_one_coordinate(corner: int)
    requires 0 <= corner < 4,
    ensures
        (cells_step::far_in_u(corner) != cells_step::far_in_u(cells_step::corner_after(corner)))
            != (cells_step::far_in_v(corner) != cells_step::far_in_v(cells_step::corner_after(corner))),
{
}

/// The name of a storage domain holds no `/` and no NUL, so it is one part of an object's path.
proof fn a_domain_name_is_one_part_of_a_path(name: Seq<u8>, at: int)
    requires bucket_step::domain_name(name), 0 <= at < name.len(),
    ensures name[at] != 47, name[at] != 0,
{
    assert(bucket_step::plain(name[at]));
}

/// Each beginning of a name is a name.
proof fn a_shorter_name_stands_too(name: Seq<u8>, length: int)
    requires bucket_step::domain_name(name), 1 <= length <= name.len(),
    ensures bucket_step::domain_name(name.take(length)),
{
    let first = name.take(length);
    assert forall|i: int| 0 <= i < first.len() implies bucket_step::plain(#[trigger] first[i]) by {
        assert(first[i] == name[i]);
    }
}

}
