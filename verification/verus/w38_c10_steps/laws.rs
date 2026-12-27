//! Composition laws for the state of a hash and the groups of a text.

use crate::{murmur3_step, utf8_step};
use vstd::prelude::*;

verus! {

/// Two states that differ still differ when the same lane has entered both.
proof fn a_lane_keeps_states_apart(one: u32, other: u32, lane: u32)
    requires one ^ murmur3_step::mix_of(lane) == other ^ murmur3_step::mix_of(lane),
    ensures one == other,
{
    let mix = murmur3_step::mix_of(lane);
    assert(one ^ mix == other ^ mix ==> one == other) by (bit_vector);
}

/// The rotation of a lane loses none of its bits.
proof fn a_turned_lane_turns_back(word: u32)
    ensures
        (murmur3_step::left_15(word) >> 15u32) | (murmur3_step::left_15(word) << 17u32) == word,
{
    assert((((word << 15u32) | (word >> 17u32)) >> 15u32) | (((word << 15u32) | (word >> 17u32)) << 17u32) == word)
        by (bit_vector);
}

/// The last mixing of a hash gives two states the same answer only if they are the same.
proof fn the_upper_bits_keep_states_apart(one: u32, other: u32)
    ensures
        murmur3_step::high_16(one) == murmur3_step::high_16(other) ==> one == other,
        murmur3_step::high_13(one) == murmur3_step::high_13(other) ==> one == other,
{
    assert(one ^ (one >> 16u32) == other ^ (other >> 16u32) ==> one == other) by (bit_vector);
    assert(one ^ (one >> 13u32) == other ^ (other >> 13u32) ==> one == other) by (bit_vector);
}

/// A byte that goes on with a group begins none, so a reader finds the next group after a broken one.
proof fn a_byte_that_goes_on_begins_nothing(first: u8, consumed: usize, next: u8)
    requires utf8_step::follows(first, consumed, next),
    ensures utf8_step::width_of(next) == 0,
{
}

/// A group of two bytes spells no code that one byte holds.
proof fn two_bytes_spell_no_shorter_code(first: u8, next: u8)
    requires utf8_step::width_of(first) == 2,
    ensures utf8_step::extend_of(utf8_step::lead_of(first, 2), next) >= 0x80,
{
    assert(((((first & 0x1fu8) as u32) << 6u32) | ((next & 0x3fu8) as u32)) >= 0x80u32) by (bit_vector)
        requires 0xc2u8 <= first, first <= 0xdfu8;
}

/// A group of three bytes spells no code that two bytes hold.
proof fn three_bytes_spell_no_shorter_code(first: u8, second: u8, third: u8)
    requires utf8_step::width_of(first) == 3, utf8_step::follows(first, 1, second),
    ensures utf8_step::extend_of(utf8_step::extend_of(utf8_step::lead_of(first, 3), second), third) >= 0x800,
{
    assert(((((((first & 0x0fu8) as u32) << 6u32) | ((second & 0x3fu8) as u32)) << 6u32) | ((third & 0x3fu8) as u32)) >= 0x800u32)
        by (bit_vector)
        requires
            0xe0u8 <= first, first <= 0xefu8, 0x80u8 <= second, second <= 0xbfu8,
            first == 0xe0u8 ==> second >= 0xa0u8;
}

}
