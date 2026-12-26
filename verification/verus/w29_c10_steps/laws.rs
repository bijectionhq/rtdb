//! Composition laws for the fields of a time zone rule and the evidence that an opened snapshot holds.

use crate::{snapshot_w29_step, tzdb_w29_step};
use vstd::prelude::*;

verus! {

/// No rule both ends its day and has a full clock behind its word.
proof fn a_rule_has_one_clock(bits: u32)
    ensures
        !(tzdb_w29_step::clock_follows(tzdb_w29_step::time_of(bits))
            && tzdb_w29_step::midnight_after(tzdb_w29_step::time_of(bits))),
{
}

/// Whatever the word, its day is one that six bits store 32 higher.
proof fn every_word_has_a_stored_day(bits: u32)
    ensures -32 <= tzdb_w29_step::day_of(bits) <= 31,
{
}

/// The one wall code past the three relative offsets is the one that a full offset follows, before the rule and after it.
proof fn each_wall_code_is_of_two_bits(bits: u32)
    ensures
        tzdb_w29_step::wall_follows(tzdb_w29_step::before_of(bits)) <==> tzdb_w29_step::before_of(bits) > 2,
        tzdb_w29_step::wall_follows(tzdb_w29_step::after_of(bits)) <==> tzdb_w29_step::after_of(bits) > 2,
{
}

/// Two bytes never stand for one short offset.
proof fn a_short_offset_has_one_byte(one: u8, other: u8)
    requires tzdb_w29_step::signed(one) == tzdb_w29_step::signed(other),
    ensures one == other,
{
}

/// A reported restore whose marker lies above the cut goes back to the cut itself, where no restore undid the cut.
proof fn a_restore_reported_above_the_cut_ends_at_it(spans: Seq<(u64, u64)>, marker: u64, cut: u64)
    requires
        snapshot_w29_step::known(spans, marker, cut),
        snapshot_w29_step::stands(spans, cut),
        cut < marker,
    ensures
        exists|i: int| 0 <= i < spans.len() && (#[trigger] spans[i]).0 == cut && spans[i].1 == marker,
{
    let i = choose|i: int| 0 <= i < spans.len() && snapshot_w29_step::reported_by(#[trigger] spans[i], marker, cut);
    assert(!snapshot_w29_step::undoes(spans[i], cut));
    assert(spans[i].0 == cut && spans[i].1 == marker);
}

/// A later restore takes no earlier one out of the history that a birth reports.
proof fn a_later_restore_keeps_the_report(spans: Seq<(u64, u64)>, later: (u64, u64), marker: u64, cut: u64)
    requires snapshot_w29_step::known(spans, marker, cut),
    ensures snapshot_w29_step::known(spans.push(later), marker, cut),
{
    let i = choose|i: int| 0 <= i < spans.len() && snapshot_w29_step::reported_by(#[trigger] spans[i], marker, cut);
    assert(spans.push(later)[i] == spans[i]);
}

/// What stays at a floor stays at every lower one.
proof fn a_lower_floor_keeps_as_much(position: u64, floor: u64, lower: u64)
    requires lower <= floor, snapshot_w29_step::kept(position, floor),
    ensures snapshot_w29_step::kept(position, lower),
{
}

}
