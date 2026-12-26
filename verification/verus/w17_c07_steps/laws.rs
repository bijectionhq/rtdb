//! Composition laws for the decisions used by the six production callers.

use crate::{codec_step, derive_step, floors_step, input_step};
use vstd::prelude::*;

verus! {

/// The tag and the marker of an opening are its own, so two floors with one digest name the same incarnations.
proof fn an_opening_is_read_from_its_part(one: floors_step::Opening, other: floors_step::Opening)
    requires
        floors_step::opening_byte(one) == floors_step::opening_byte(other),
        floors_step::restored_marker(one) == floors_step::restored_marker(other),
    ensures one == other,
{
    match one {
        floors_step::Opening::Unsaid => {}
        floors_step::Opening::Birth => {}
        floors_step::Opening::RestoredAt(marker) => {
            assert(floors_step::restored_marker(one) == Some(marker));
        }
    }
}

/// A seal binds one content and one activation.
proof fn a_seal_binds_one_content(activation: u64, version: u64, later: u64, signed: Seq<u8>, content: Seq<u8>, changed: Seq<u8>)
    requires
        floors_step::binds(activation, version, signed, content),
        floors_step::binds(activation, later, signed, changed),
    ensures version == later, content == changed,
{
}

/// A mark tells whether its field stands, as the tag of a truth value does.
proof fn a_mark_is_the_tag_of_a_truth_value(present: bool)
    ensures floors_step::mark(present) == codec_step::truth(present),
{
}

/// Sizes add up to the same count in any order, also at the end of the range.
proof fn counted_bytes_ignore_their_order(one: usize, other: usize, more: usize)
    ensures
        derive_step::capped(derive_step::capped(one + other) + more)
            == derive_step::capped(one + derive_step::capped(other + more)),
{
}

/// A boundary that a later time still waits for was ahead of each earlier one.
proof fn a_boundary_ahead_was_always_ahead(earlier: i64, later: i64, at: i64)
    requires earlier <= later, derive_step::waits(later, at),
    ensures derive_step::waits(earlier, at),
{
}

/// A size that can be reserved is counted as it is. Only one past the range is capped.
proof fn a_size_that_fits_is_not_capped(bytes: int)
    requires 0 <= bytes,
    ensures match input_step::addressed(bytes) {
        Some(size) => derive_step::capped(bytes) == size,
        None => derive_step::capped(bytes) == usize::MAX,
    },
{
}

/// The words of a joined number are those that it was joined from.
proof fn a_joined_number_has_its_words(high: u64, low: u64)
    ensures
        codec_step::upper(codec_step::both(high, low)) == high,
        codec_step::both(high, low) as u64 == low,
{
    let n = codec_step::both(high, low);
    assert((n >> 64u128) as u64 == high && n as u64 == low) by (bit_vector)
        requires n == ((high as u128) << 64u128) | low as u128;
}

/// Each position of a window finds the same window.
proof fn a_window_holds_its_positions(position: u64, other: u64)
    requires
        input_step::window_of(position) <= other,
        other < input_step::window_of(position) + 1048576,
    ensures input_step::window_of(other) == input_step::window_of(position),
{
}

/// The window of a position within the object reaches past the position.
proof fn a_window_reaches_past_its_position(size: u64, position: u64)
    requires position < size,
    ensures
        0 <= input_step::window_of(position),
        position < input_step::window_of(position)
            + input_step::window_length(size, input_step::window_of(position) as u64),
{
}

}
