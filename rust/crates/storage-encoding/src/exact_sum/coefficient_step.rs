//! The arithmetic of a signed coefficient over the 32 little-endian bytes that hold it.
//!
//! Each step reads the bytes as four limbs, takes one proved step over the limbs and writes them back.
//! `coefficient.rs` hands over the bytes of its physical type and wraps the answer.
//! The Verus area `coefficient_bytes` states that a widened integer is read back and that opposites cancel.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use super::{coefficients::{layout, written}, state::{same, wraps}, sum_step::below_zero};
#[cfg(verus_keep_ghost)]
use rtdb_scalar::limbs::{base, low, low_is_below_its_place, place};
#[cfg(verus_keep_ghost)]
use vstd::{bytes::{lemma_auto_spec_u64_to_from_le_bytes, spec_u64_from_le_bytes, spec_u64_to_le_bytes}, prelude::*};

use super::{coefficients::{add_modulo, decode, encode, sign_bit}, magnitude::negated, sum_step::{read_integer, wide_integer}};

#[cfg(verus_keep_ghost)]
verus! {

/// The four limbs that the bytes hold, the lowest first.
pub open spec fn limbs_of(bytes: Seq<u8>) -> Seq<u64> {
    seq![
        spec_u64_from_le_bytes(bytes.subrange(0, 8)), spec_u64_from_le_bytes(bytes.subrange(8, 16)),
        spec_u64_from_le_bytes(bytes.subrange(16, 24)), spec_u64_from_le_bytes(bytes.subrange(24, 32)),
    ]
}

/// The number that the bytes hold, modulo the size of a coefficient.
pub open spec fn held(bytes: Seq<u8>) -> int { low(limbs_of(bytes), 4) }

/// The number that the bytes hold in two's complement.
pub open spec fn signed(bytes: Seq<u8>) -> int { written(limbs_of(bytes), 4) }

/// Bytes laid out from four limbs give those limbs back.
proof fn limbs_are_read_back(words: Seq<u64>, bytes: Seq<u8>)
    requires words.len() == 4, layout(words) == bytes,
    ensures limbs_of(bytes) == words,
{
    lemma_auto_spec_u64_to_from_le_bytes();
    let (a, b) = (spec_u64_to_le_bytes(words[0]), spec_u64_to_le_bytes(words[1]));
    let (c, d) = (spec_u64_to_le_bytes(words[2]), spec_u64_to_le_bytes(words[3]));
    assert(a.len() == 8 && b.len() == 8 && c.len() == 8 && d.len() == 8);
    assert(bytes == a + b + c + d);
    assert(bytes.subrange(0, 8) =~= a);
    assert(bytes.subrange(8, 16) =~= b);
    assert(bytes.subrange(16, 24) =~= c);
    assert(bytes.subrange(24, 32) =~= d);
    assert(limbs_of(bytes) =~= words);
}

/// The highest bit of four limbs is the sign of the number that they write.
proof fn the_top_bit_is_the_sign(words: Seq<u64>)
    requires words.len() == 4,
    ensures (words[3] >= 0x8000_0000_0000_0000) == (written(words, 4) < 0),
{
    let half = 0x8000_0000_0000_0000int;
    let (top, weight, rest) = (words[3] as int, place(3), low(words, 3));
    low_is_below_its_place(words, 3);
    low_is_below_its_place(words, 4);
    assert(low(words, 4) == rest + top * weight);
    assert(place(4) == weight * base());
    assert(weight * base() == 2 * (half * weight)) by (nonlinear_arith) requires base() == 2 * half;
    if top >= half {
        assert(top * weight >= half * weight) by (nonlinear_arith) requires top >= half, weight > 0;
    } else {
        assert(top * weight + weight <= half * weight) by (nonlinear_arith) requires top + 1 <= half, weight > 0;
    }
}

}

/// The sum, modulo 2^256.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures same(held(out@), held(left@) + held(right@), place(4))))]
pub(super) fn added(left: [u8; 32], right: [u8; 32]) -> [u8; 32] {
    let (one, other) = (decode(left), decode(right));
    let sum = add_modulo(one, other);
    let out = encode(sum);
    #[cfg(verus_keep_ghost)]
    proof! {
        limbs_are_read_back(one@, left@);
        limbs_are_read_back(other@, right@);
        limbs_are_read_back(sum@, out@);
    }
    out
}

/// The number with its sign changed, modulo 2^256. The lowest number is its own opposite.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures same(held(out@), -held(bytes@), place(4))))]
pub(super) fn opposite(bytes: [u8; 32]) -> [u8; 32] {
    let words = decode(bytes);
    let turned = negated(words);
    let out = encode(turned);
    #[cfg(verus_keep_ghost)]
    proof! {
        limbs_are_read_back(words@, bytes@);
        limbs_are_read_back(turned@, out@);
        low_is_below_its_place(words@, 4);
        if held(bytes@) == 0 {
            assert(wraps(held(out@), -held(bytes@), place(4), 0));
        } else {
            assert(wraps(held(out@), -held(bytes@), place(4), 1));
        }
    }
    out
}

/// Whether the number lies below zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (signed(bytes@) < 0)))]
pub(super) fn is_negative(bytes: [u8; 32]) -> bool {
    let words = decode(bytes);
    #[cfg(verus_keep_ghost)]
    proof! {
        limbs_are_read_back(words@, bytes@);
        the_top_bit_is_the_sign(words@);
    }
    sign_bit(words)
}

/// An integer of 128 bits, with its sign repeated above it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    limbs_of(out@)[0] == value as u64,
    limbs_of(out@)[1] == ((value as u128) >> 64u128) as u64,
    limbs_of(out@)[2] == if value < 0 { u64::MAX } else { 0u64 },
    limbs_of(out@)[3] == limbs_of(out@)[2],
    below_zero(limbs_of(out@)[1]) == (value < 0),
))]
pub(super) fn widened(value: i128) -> [u8; 32] {
    let words = wide_integer(value);
    let out = encode(words);
    #[cfg(verus_keep_ghost)]
    proof! { limbs_are_read_back(words@, out@); }
    out
}

/// The integer of 128 bits, or nothing where the upper half does more than repeat its sign.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (if below_zero(limbs_of(bytes@)[1]) {
        limbs_of(bytes@)[2] == u64::MAX && limbs_of(bytes@)[3] == u64::MAX
    } else {
        limbs_of(bytes@)[2] == 0 && limbs_of(bytes@)[3] == 0
    }),
    out matches Some(value) ==>
        value == (((limbs_of(bytes@)[1] as u128) << 64u128) | limbs_of(bytes@)[0] as u128) as i128,
))]
pub(super) fn narrowed(bytes: [u8; 32]) -> Option<i128> {
    let words = decode(bytes);
    #[cfg(verus_keep_ghost)]
    proof! { limbs_are_read_back(words@, bytes@); }
    read_integer(words)
}
