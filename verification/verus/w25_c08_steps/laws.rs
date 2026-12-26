//! Composition laws for production decisions and vector axes.

use crate::{construction_step as construction, gather_step as gather, limits_step as limits, page_view_step as view, picks, vector};
use vstd::prelude::*;

verus! {

proof fn cross_axes_are_distinct_and_cyclic(i: usize)
    requires i < 3,
    ensures
        vector::successor(vector::predecessor(i)) == i,
        vector::predecessor(vector::successor(i)) == i,
        vector::successor(i) != vector::predecessor(i),
{
}

/// Fragments that follow one another have together the rows of the whole.
proof fn fragments_add_up(start: int, middle: int, end: int)
    requires start <= middle <= end,
    ensures gather::reach(start, middle) + gather::reach(middle, end) == gather::reach(start, end),
{
}

/// A source with more columns has every column that a narrower one has.
proof fn a_wider_source_has_every_position(positions: Seq<usize>, width: int, wider: int)
    requires width <= wider, picks::within(positions, width),
    ensures picks::within(positions, wider),
{
}

fn widening_preserves_the_projection(positions: &[usize], width: usize, wider: usize)
    requires width <= wider,
{
    let before = picks::columns_fit(positions, width);
    let after = picks::columns_fit(positions, wider);
    if before {
        proof { a_wider_source_has_every_position(positions@, width as int, wider as int); }
        assert(after);
    }
}

fn a_detached_fragment_keeps_its_rows(start: usize, middle: usize, end: usize)
    requires start <= middle <= end,
{
    let left = gather::fragment_rows(start, middle);
    let right = gather::fragment_rows(middle, end);
    let whole = gather::fragment_rows(start, end);
    proof { fragments_add_up(start as int, middle as int, end as int); }
    assert(left + right == whole);
}

/// A charge that is addressable is not less than any part of it.
proof fn a_charge_covers_its_parts(one: int, other: int)
    requires 0 <= one, 0 <= other,
    ensures gather::addressable(one + other) matches Some(bytes) ==> one <= bytes && other <= bytes,
{
}

/// A step that was measured is never told as one that was not seen.
proof fn a_measured_step_is_seen(millis: int)
    ensures limits::kept_ms(millis) > 0,
{
}

/// A longer step never counts for less.
proof fn a_longer_step_counts_for_no_less(millis: int, longer: int)
    requires millis <= longer,
    ensures limits::kept_ms(millis) <= limits::kept_ms(longer),
{
}

/// The patch of an entry is listed once its slot is taken, and no slot takes a patch off the list.
proof fn a_taken_slot_is_listed(slot: view::Slot, held: int)
    requires slot matches view::Slot::Known(at) ==> at < held, slot matches view::Slot::Next(at) ==> at == held,
    ensures view::place(slot) < view::listed(slot, held), held <= view::listed(slot, held),
{
}

/// A zero without its sign is still zero, so that writing it twice is writing it once.
proof fn a_plain_zero_stays_plain(x: f64, once: f64, twice: f64)
    requires construction::plain(x, once), construction::plain(once, twice),
    ensures once == twice,
{
    assert(0.0f64.ieee_le(0.0f64)) by (bit_vector);
}

}
