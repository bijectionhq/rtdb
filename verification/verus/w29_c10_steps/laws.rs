//! Fields of a time zone rule.

use crate::tzdb_w29_step;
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

}
