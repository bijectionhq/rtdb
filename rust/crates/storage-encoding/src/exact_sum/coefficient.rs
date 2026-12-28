//! Signed 256-bit coefficients for index totals and additive contributor digests.
//! Arrow builds store the coefficient directly in the physical decimal type.
//! Both layouts use the same four little-endian limbs for arithmetic.

use super::{coefficients, magnitude::negated, sum_step};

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

fn words(value: Coefficient) -> [u64; 4] {
    coefficients::decode(value.to_le_bytes())
}

fn coefficient(words: [u64; 4]) -> Coefficient {
    Coefficient::from_le_bytes(coefficients::encode(words))
}

pub fn widen(value: i128) -> Coefficient { coefficient(sum_step::wide_integer(value)) }

pub fn narrow(value: Coefficient) -> Option<i128> { sum_step::read_integer(words(value)) }

pub fn negative(value: Coefficient) -> bool { coefficients::sign_bit(words(value)) }

/// An addressable number of i128 contributions fits exactly.
/// Digests use the same addition modulo 2^256.
pub fn add(left: Coefficient, right: Coefficient) -> Coefficient {
    coefficient(coefficients::add_modulo(words(left), words(right)))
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
