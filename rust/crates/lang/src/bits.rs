//! The operators over the bits of an integer: `&`, `|`, `#`, `<<` and `>>`.
//!
//! An integer is its two's complement, as long as one likes. So a result of `&`, `|` and `#` lies in each integer type
//! that holds both operands, signed or not, and never overflows. A shift is the one of PostgreSQL: it counts by the low
//! bits of its count, and what leaves the type to the left is gone. `verification/verus/bits` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::coercion::Width;

#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::coercion::{fits, most};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum BitOp {
    And,
    Or,
    Xor,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum BitInput { Null, Integer(i128), Other }

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum BitPair { Null, Integers(i128, i128), Mismatch }

/// A missing operand suppresses a type error on the other side.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Null <==> (left is Null || right is Null),
    out is Mismatch <==> (!(left is Null) && !(right is Null) && (left is Other || right is Other)),
    out matches BitPair::Integers(a, b) ==> left == BitInput::Integer(a) && right == BitInput::Integer(b),
))]
pub(crate) fn bit_pair(left: BitInput, right: BitInput) -> BitPair {
    match (left, right) {
        (BitInput::Null, _) | (_, BitInput::Null) => BitPair::Null,
        (BitInput::Integer(a), BitInput::Integer(b)) => BitPair::Integers(a, b),
        (BitInput::Other, _) | (_, BitInput::Other) => BitPair::Mismatch,
    }
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum ShiftCount { Null, Count(i64), Mismatch, Overflow }

/// The count is checked before interpreting the left operand, unless either is NULL.
/// The narrower INTEGER check depends on the left width and belongs to `shifted`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Null <==> (left_null || count is Null),
    out is Mismatch <==> (!left_null && count is Other),
    out is Overflow <==> (!left_null && (count matches BitInput::Integer(n) && !(i64::MIN <= n <= i64::MAX))),
    out matches ShiftCount::Count(n) ==> count == BitInput::Integer(n as i128),
))]
pub(crate) fn shift_count(left_null: bool, count: BitInput) -> ShiftCount {
    if left_null { return ShiftCount::Null; }
    match count {
        BitInput::Null => ShiftCount::Null,
        BitInput::Other => ShiftCount::Mismatch,
        BitInput::Integer(n) => {
            if n < i64::MIN as i128 || n > i64::MAX as i128 { ShiftCount::Overflow }
            else { ShiftCount::Count(n as i64) }
        }
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn missing_bits_suppress_mismatches_and_out_of_range_counts() {
    use BitInput::{Integer, Null, Other};
    assert_eq!(bit_pair(Null, Other), BitPair::Null);
    assert_eq!(bit_pair(Other, Null), BitPair::Null);
    assert_eq!(bit_pair(Other, Integer(7)), BitPair::Mismatch);
    assert_eq!(bit_pair(Integer(9), Integer(-7)), BitPair::Integers(9, -7));
    let high = Integer(i128::from(i64::MAX) + 1);
    assert_eq!(shift_count(true, high), ShiftCount::Null);
    assert_eq!(shift_count(false, high), ShiftCount::Overflow);
    assert_eq!(shift_count(false, Null), ShiftCount::Null);
    assert_eq!(shift_count(false, Other), ShiftCount::Mismatch);
    for n in [i64::MIN, -1, 0, i64::MAX] {
        assert_eq!(shift_count(false, Integer(n.into())), ShiftCount::Count(n));
    }
}

#[cfg(verus_keep_ghost)]
verus! {

/// Bit `at` of a number, the lowest first.
pub open spec fn bit(number: i128, at: i128) -> bool { (number >> (at as u128)) & 1 == 1 }

pub open spec fn bit_of(number: i64, at: i64) -> bool { (number >> (at as u64)) & 1 == 1 }

pub open spec fn joined(op: BitOp, left: bool, right: bool) -> bool {
    match op {
        BitOp::And => left && right,
        BitOp::Or => left || right,
        BitOp::Xor => left != right,
    }
}

/// The unsigned integer type of this width holds the number.
pub open spec fn fits_unsigned(number: int, width: Width) -> bool { 0 <= number <= 2 * most(width) + 1 }

pub open spec fn length(width: Width) -> int {
    match width { Width::W8 => 8, Width::W16 => 16, Width::W32 => 32, Width::W64 => 64 }
}

/// The places that a shift moves.
pub open spec fn places(width: Width, count: i64) -> i64 { if width is W64 { count & 63 } else { count & 31 } }

/// The bit that a shift brings to `at`. The sign follows from the left where `>>` runs out of bits.
pub open spec fn brought(left: bool, value: i64, by: i64, at: i64) -> bool {
    if left {
        at >= by && bit_of(value, (at - by) as i64)
    } else {
        bit_of(value, if at + by < 64 { (at + by) as i64 } else { 63 })
    }
}

}

/// The high 53 bits form an exact binary64 numerator over a fixed power of two.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == bits >> 11,
    out.1 == 0x20_0000_0000_0000u64,
    out.0 < out.1,
))]
pub(crate) fn random_fraction(bits: u64) -> (u64, u64) {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert((bits >> 11u64) < 0x20_0000_0000_0000u64) by (bit_vector);
    }
    (bits >> 11, 0x20_0000_0000_0000u64)
}

/// Stamp the UUID version and variant while preserving all ten payload bits in these octets.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 >> 4 == 4, out.1 >> 6 == 2,
    out.0 & 15 == sixth & 15, out.1 & 63 == eighth & 63,
))]
pub(crate) fn uuid_v4_octets(sixth: u8, eighth: u8) -> (u8, u8) {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(((sixth & 0x0fu8) | 0x40u8) >> 4u8 == 4u8) by (bit_vector);
        assert(((eighth & 0x3fu8) | 0x80u8) >> 6u8 == 2u8) by (bit_vector);
        assert(((sixth & 0x0fu8) | 0x40u8) & 15u8 == sixth & 15u8) by (bit_vector);
        assert(((eighth & 0x3fu8) | 0x80u8) & 63u8 == eighth & 63u8) by (bit_vector);
    }
    ((sixth & 0x0f) | 0x40, (eighth & 0x3f) | 0x80)
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn entropy_keeps_all_payload_bits() {
    let scale = 1u64 << 53;
    assert_eq!(random_fraction(u64::MAX), (scale - 1, scale));
    assert_eq!(random_fraction(2047), (0, scale));
    assert_eq!(random_fraction(2048), (1, scale));
    assert_eq!(uuid_v4_octets(0, 0), (0x40, 0x80));
    assert_eq!(uuid_v4_octets(255, 255), (0x4f, 0xbf));
}

/// Complementing a sign-extended integer preserves every signed width that held it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    forall|at: i64| 0 <= at < 64 ==> #[trigger] bit_of(out, at) == !bit_of(value, at),
    forall|width: Width| #[trigger] fits(value as int, width) ==> fits(out as int, width),
))]
pub(crate) fn complemented(value: i64) -> i64 {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|at: i64| 0 <= at < 64 implies
            #[trigger] bit_of(!value, at) == !bit_of(value, at) by {
            let u = at as u64;
            assert(((!value >> u) & 1 == 1) == !((value >> u) & 1 == 1)) by (bit_vector) requires u < 64;
        }
        assert(-0x80 <= value <= 0x7f ==> -0x80 <= !value <= 0x7f) by (bit_vector);
        assert(-0x8000 <= value <= 0x7fff ==> -0x8000 <= !value <= 0x7fff) by (bit_vector);
        assert(-0x8000_0000 <= value <= 0x7fff_ffff ==> -0x8000_0000 <= !value <= 0x7fff_ffff) by (bit_vector);
    }
    !value
}

/// `left op right`, bit by bit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    forall|at: i128| 0 <= at < 128 ==> #[trigger] bit(out, at) == joined(op, bit(left, at), bit(right, at)),
    forall|width: Width| #[trigger] fits(left as int, width) && fits(right as int, width) ==> fits(out as int, width),
    forall|width: Width| #[trigger] fits_unsigned(left as int, width) && fits_unsigned(right as int, width)
        ==> fits_unsigned(out as int, width),
))]
pub fn combined(op: BitOp, left: i128, right: i128) -> i128 {
    #[cfg(verus_keep_ghost)]
    proof! {
        let (a, b) = (left, right);
        assert forall|at: i128| 0 <= at < 128 implies
            #[trigger] bit(a & b, at) == (bit(a, at) && bit(b, at)) by {
            let u = at as u128;
            assert((((a & b) >> u) & 1 == 1) == ((a >> u) & 1 == 1 && (b >> u) & 1 == 1)) by (bit_vector) requires u < 128;
        }
        assert forall|at: i128| 0 <= at < 128 implies
            #[trigger] bit(a | b, at) == (bit(a, at) || bit(b, at)) by {
            let u = at as u128;
            assert((((a | b) >> u) & 1 == 1) == ((a >> u) & 1 == 1 || (b >> u) & 1 == 1)) by (bit_vector) requires u < 128;
        }
        assert forall|at: i128| 0 <= at < 128 implies
            #[trigger] bit(a ^ b, at) == (bit(a, at) != bit(b, at)) by {
            let u = at as u128;
            assert((((a ^ b) >> u) & 1 == 1) == (((a >> u) & 1 == 1) != ((b >> u) & 1 == 1))) by (bit_vector) requires u < 128;
        }
        assert(-0x80 <= a <= 0x7f && -0x80 <= b <= 0x7f ==> -0x80 <= (a & b) <= 0x7f && -0x80 <= (a | b) <= 0x7f && -0x80 <= (a ^ b) <= 0x7f) by (bit_vector);
        assert(-0x8000 <= a <= 0x7fff && -0x8000 <= b <= 0x7fff ==> -0x8000 <= (a & b) <= 0x7fff && -0x8000 <= (a | b) <= 0x7fff && -0x8000 <= (a ^ b) <= 0x7fff) by (bit_vector);
        assert(-0x8000_0000 <= a <= 0x7fff_ffff && -0x8000_0000 <= b <= 0x7fff_ffff ==> -0x8000_0000 <= (a & b) <= 0x7fff_ffff && -0x8000_0000 <= (a | b) <= 0x7fff_ffff && -0x8000_0000 <= (a ^ b) <= 0x7fff_ffff) by (bit_vector);
        assert(-0x8000_0000_0000_0000 <= a <= 0x7fff_ffff_ffff_ffff && -0x8000_0000_0000_0000 <= b <= 0x7fff_ffff_ffff_ffff ==> -0x8000_0000_0000_0000 <= (a & b) <= 0x7fff_ffff_ffff_ffff && -0x8000_0000_0000_0000 <= (a | b) <= 0x7fff_ffff_ffff_ffff && -0x8000_0000_0000_0000 <= (a ^ b) <= 0x7fff_ffff_ffff_ffff) by (bit_vector);
        assert(0 <= a <= 0xff && 0 <= b <= 0xff ==> 0 <= (a & b) <= 0xff && 0 <= (a | b) <= 0xff && 0 <= (a ^ b) <= 0xff) by (bit_vector);
        assert(0 <= a <= 0xffff && 0 <= b <= 0xffff ==> 0 <= (a & b) <= 0xffff && 0 <= (a | b) <= 0xffff && 0 <= (a ^ b) <= 0xffff) by (bit_vector);
        assert(0 <= a <= 0xffff_ffff && 0 <= b <= 0xffff_ffff ==> 0 <= (a & b) <= 0xffff_ffff && 0 <= (a | b) <= 0xffff_ffff && 0 <= (a ^ b) <= 0xffff_ffff) by (bit_vector);
        assert(0 <= a <= 0xffff_ffff_ffff_ffff && 0 <= b <= 0xffff_ffff_ffff_ffff ==> 0 <= (a & b) <= 0xffff_ffff_ffff_ffff && 0 <= (a | b) <= 0xffff_ffff_ffff_ffff && 0 <= (a ^ b) <= 0xffff_ffff_ffff_ffff) by (bit_vector);
    }
    match op {
        BitOp::And => left & right,
        BitOp::Or => left | right,
        BitOp::Xor => left ^ right,
    }
}

/// `value << count` or `value >> count` over the integer type of this width, or none where the count of a type below
/// BIGINT is no INTEGER.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires fits(value as int, width),
    ensures
        out is None <==> !(width is W64) && !fits(count as int, Width::W32),
        out matches Some(moved) ==> fits(moved as int, width),
        out matches Some(moved) ==> forall|at: i64| 0 <= at < length(width) ==>
            #[trigger] bit_of(moved, at) == brought(left, value, places(width, count), at),
))]
pub fn shifted(left: bool, value: i64, width: Width, count: i64) -> Option<i64> {
    let by_i64 = match width {
        Width::W64 => count & 63,
        _ => {
            if count < -0x8000_0000 || count > 0x7fff_ffff { return None; }
            count & 31
        }
    };
    #[cfg(verus_keep_ghost)]
    proof! { assert(0 <= (count & 63) < 64 && 0 <= (count & 31) < 32) by (bit_vector); }
    let by: u64 = by_i64 as u64;
    let spare: u64 = match width { Width::W8 => 56, Width::W16 => 48, Width::W32 => 32, Width::W64 => 0 };
    #[cfg(verus_keep_ghost)]
    proof! {
        let cut = ((value << by) << spare) >> spare;
        assert forall|at: i64| 0 <= at < 64 - spare implies #[trigger] bit_of(cut, at) == brought(true, value, by_i64, at) by {
            let u = at as u64;
            assert(((((value << by) << spare) >> spare) >> u) & 1 == ((value << by) >> u) & 1) by (bit_vector)
                requires spare < 64, u < sub(64u64, spare);
            if at >= by_i64 {
                assert(((value << by) >> u) & 1 == (value >> sub(u, by)) & 1) by (bit_vector) requires by <= u < 64;
            } else {
                assert(((value << by) >> u) & 1 == 0) by (bit_vector) requires u < by < 64;
            }
        }
        assert forall|at: i64| 0 <= at < 64 implies #[trigger] bit_of(value >> by, at) == brought(false, value, by_i64, at) by {
            let u = at as u64;
            if at + by_i64 < 64 {
                assert(((value >> by) >> u) & 1 == (value >> add(u, by)) & 1) by (bit_vector) requires u < 64, by < 64, add(u, by) < 64;
            } else {
                assert(((value >> by) >> u) & 1 == (value >> 63u64) & 1) by (bit_vector) requires u < 64, by < 64, add(u, by) >= 64;
            }
        }
        assert(-0x80 <= ((value << by) << 56u64) >> 56u64 <= 0x7f) by (bit_vector);
        assert(-0x8000 <= ((value << by) << 48u64) >> 48u64 <= 0x7fff) by (bit_vector);
        assert(-0x8000_0000 <= ((value << by) << 32u64) >> 32u64 <= 0x7fff_ffff) by (bit_vector);
        assert(value >= 0 ==> 0 <= (value >> by) <= value) by (bit_vector) requires by < 64;
        assert(value < 0 ==> value <= (value >> by) < 0) by (bit_vector) requires by < 64;
    }
    Some(if left { ((value << by) << spare) >> spare } else { value >> by })
}

/// (Unrun.)
#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn bits_stay_in_the_type_and_shifts_drop_what_leaves_it() {
    assert_eq!(complemented(i64::MIN), i64::MAX);
    assert_eq!(complemented(127), -128);
    assert_eq!(complemented(-1), 0);
    let high = 1i128 << 63;
    assert_eq!(combined(BitOp::And, high | 1, u64::MAX.into()), high | 1);
    assert_eq!(combined(BitOp::Or, high, 1), high | 1);
    assert_eq!(combined(BitOp::Xor, -1, 5), -6);
    assert_eq!(shifted(true, 127, Width::W8, 1), Some(-2));
    assert_eq!(shifted(true, 1, Width::W64, 65), Some(2));
    assert_eq!(shifted(false, -4, Width::W32, 1), Some(-2));
    assert_eq!(shifted(true, 1, Width::W32, 1 << 31), None);
}
