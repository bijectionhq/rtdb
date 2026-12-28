//! Signed 256-bit coefficients for index totals and additive contributor digests.
//! Arrow builds store the coefficient directly in the physical decimal type.
//! Both layouts use the same four little-endian limbs for arithmetic.

use super::{magnitude::negated, sum_step};

#[cfg(feature = "arrow")]
pub use arrow_buffer::i256 as Coefficient;

#[cfg(not(feature = "arrow"))]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Coefficient([u8; 32]);

#[cfg(not(feature = "arrow"))]
impl Coefficient {
    pub fn from_le_bytes(bytes: [u8; 32]) -> Self { Self(bytes) }
    pub fn to_le_bytes(self) -> [u8; 32] { self.0 }
}

#[allow(clippy::indexing_slicing, reason = "The four limb offsets are bounded by the coefficient width.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod limbs {
    use super::super::{state::add_limbs, sum_step};
    #[cfg(verus_keep_ghost)]
    use super::super::state::same;
    #[cfg(verus_keep_ghost)]
    use rtdb_value::limbs::{low, place};
    #[cfg(verus_keep_ghost)]
    use vstd::{
        bytes::{lemma_auto_spec_u64_to_from_le_bytes, spec_u64_from_le_bytes,
            spec_u64_to_le_bytes, spec_u64_to_le_bytes_open, spec_u64_to_le_bytes_to_open},
        prelude::*,
    };

    #[cfg(verus_keep_ghost)]
    verus! {
        pub open spec fn layout(words: Seq<u64>) -> Seq<u8>
            recommends words.len() == 4,
        {
            spec_u64_to_le_bytes(words[0]) + spec_u64_to_le_bytes(words[1])
                + spec_u64_to_le_bytes(words[2]) + spec_u64_to_le_bytes(words[3])
        }
    }

    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires start <= 24,
        ensures spec_u64_to_le_bytes(out) == bytes@.subrange(start as int, start + 8),
    ))]
    fn read_word(bytes: &[u8; 32], start: usize) -> u64 {
        let part = [
            bytes[start], bytes[start + 1], bytes[start + 2], bytes[start + 3],
            bytes[start + 4], bytes[start + 5], bytes[start + 6], bytes[start + 7],
        ];
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(part@ =~= bytes@.subrange(start as int, start + 8));
            lemma_auto_spec_u64_to_from_le_bytes();
            assert(spec_u64_to_le_bytes(spec_u64_from_le_bytes(part@)) == part@);
        }
        u64::from_le_bytes(part)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures layout(out@) == bytes@))]
    pub(super) fn decode(bytes: [u8; 32]) -> [u64; 4] {
        let words = [read_word(&bytes, 0), read_word(&bytes, 8), read_word(&bytes, 16), read_word(&bytes, 24)];
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(bytes@.subrange(0, 8) + bytes@.subrange(8, 16)
                + bytes@.subrange(16, 24) + bytes@.subrange(24, 32) =~= bytes@);
        }
        words
    }

    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == spec_u64_to_le_bytes(n)))]
    fn write_word(n: u64) -> [u8; 8] {
        let part = [
            (n & 255) as u8, ((n >> 8u64) & 255) as u8, ((n >> 16u64) & 255) as u8, ((n >> 24u64) & 255) as u8,
            ((n >> 32u64) & 255) as u8, ((n >> 40u64) & 255) as u8, ((n >> 48u64) & 255) as u8, ((n >> 56u64) & 255) as u8,
        ];
        #[cfg(verus_keep_ghost)]
        proof! {
            spec_u64_to_le_bytes_to_open(n);
            assert(part@ =~= spec_u64_to_le_bytes_open(n));
        }
        part
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == layout(words@)))]
    pub(super) fn encode(words: [u64; 4]) -> [u8; 32] {
        let a = write_word(words[0]);
        let b = write_word(words[1]);
        let c = write_word(words[2]);
        let d = write_word(words[3]);
        let bytes = [
            a[0], a[1], a[2], a[3], a[4], a[5], a[6], a[7],
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
            c[0], c[1], c[2], c[3], c[4], c[5], c[6], c[7],
            d[0], d[1], d[2], d[3], d[4], d[5], d[6], d[7],
        ];
        #[cfg(verus_keep_ghost)]
        proof! { assert(bytes@ =~= a@ + b@ + c@ + d@); }
        bytes
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (words@[3] >= 0x8000_0000_0000_0000)))]
    pub(super) fn sign_bit(words: [u64; 4]) -> bool {
        sum_step::is_negative(words[3])
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        same(low(out@, 4), low(left@, 4) + low(right@, 4), place(4)),
    ))]
    pub(super) fn add_modulo(left: [u64; 4], right: [u64; 4]) -> [u64; 4] {
        let mut result = left;
        add_limbs(&mut result, &right);
        result
    }
}

fn words(value: Coefficient) -> [u64; 4] {
    limbs::decode(value.to_le_bytes())
}

fn coefficient(words: [u64; 4]) -> Coefficient {
    Coefficient::from_le_bytes(limbs::encode(words))
}

pub fn widen(value: i128) -> Coefficient { coefficient(sum_step::wide_integer(value)) }

pub fn narrow(value: Coefficient) -> Option<i128> { sum_step::read_integer(words(value)) }

pub fn negative(value: Coefficient) -> bool { limbs::sign_bit(words(value)) }

/// An addressable number of i128 contributions fits exactly.
/// Digests use the same addition modulo 2^256.
pub fn add(left: Coefficient, right: Coefficient) -> Coefficient {
    coefficient(limbs::add_modulo(words(left), words(right)))
}

pub fn negate(value: Coefficient) -> Coefficient { coefficient(negated(words(value))) }

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_coefficient_bit_keeps_its_little_endian_position() {
        for bit in 0..256 {
            let mut bytes = [0u8; 32];
            bytes[bit / 8] = 1 << (bit % 8);
            let mut limbs = [0u64; 4];
            limbs[bit / 64] = 1 << (bit % 64);
            assert_eq!(words(Coefficient::from_le_bytes(bytes)), limbs);
            assert_eq!(coefficient(limbs).to_le_bytes(), bytes);
            assert_eq!(negative(coefficient(limbs)), bit == 255);
        }
    }

    #[cfg(feature = "arrow")]
    #[test]
    fn four_limb_arithmetic_matches_arrow_across_the_full_width() {
        let pattern = Coefficient::from_le_bytes(std::array::from_fn(|i| (i * 41) as u8));
        let values = [pattern, Coefficient::MIN, Coefficient::MAX, widen(-1), widen(1), widen(i128::MIN)];
        for left in values {
            assert_eq!(narrow(left), left.to_i128());
            assert_eq!(negative(left), left < Coefficient::ZERO);
            assert_eq!(negate(left), Coefficient::ZERO.wrapping_sub(left));
            for right in values {
                assert_eq!(add(left, right), left.wrapping_add(right));
            }
        }
    }

    #[test]
    fn coefficient_bytes_and_carries_are_independent_of_arrow() {
        for value in [i128::MIN, -1, 0, 1, i128::MAX] {
            let mut expected = [if value < 0 { 0xff } else { 0 }; 32];
            expected[..16].copy_from_slice(&value.to_le_bytes());
            assert_eq!(widen(value).to_le_bytes(), expected);
            assert_eq!(narrow(Coefficient::from_le_bytes(expected)), Some(value));
            assert_eq!(negative(widen(value)), value < 0);
        }
        let high = add(widen(i128::MAX), widen(1));
        assert_eq!(narrow(high), None);
        assert!(!negative(high));
        assert_eq!(narrow(negate(high)), Some(i128::MIN));
        assert_eq!(add(high, negate(high)), widen(0));
        assert_eq!(add(Coefficient::from_le_bytes([0xff; 32]), widen(1)), widen(0));
        let pattern = Coefficient::from_le_bytes(std::array::from_fn(|i| i as u8));
        assert_eq!(add(pattern, negate(pattern)), widen(0));
    }
}
