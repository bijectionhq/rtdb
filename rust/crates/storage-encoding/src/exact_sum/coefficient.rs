//! Signed 256-bit coefficients for index totals and additive contributor digests.
//! Arrow builds store the coefficient directly in the physical decimal type.
//! Both layouts use the same four little-endian limbs for arithmetic.

use super::{magnitude::negated, state::add_limbs, sum_step};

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
    let mut parts = [[0; 8]; 4];
    parts.copy_from_slice(value.to_le_bytes().as_chunks::<8>().0);
    parts.map(u64::from_le_bytes)
}

fn coefficient(words: [u64; 4]) -> Coefficient {
    let mut bytes = [0; 32];
    bytes.copy_from_slice(words.map(u64::to_le_bytes).as_flattened());
    Coefficient::from_le_bytes(bytes)
}

pub fn widen(value: i128) -> Coefficient { coefficient(sum_step::wide_integer(value)) }

pub fn narrow(value: Coefficient) -> Option<i128> { sum_step::read_integer(words(value)) }

pub fn negative(value: Coefficient) -> bool {
    let [_, _, _, top] = words(value);
    sum_step::is_negative(top)
}

/// An addressable number of i128 contributions fits exactly.
/// Digests use the same addition modulo 2^256.
pub fn add(left: Coefficient, right: Coefficient) -> Coefficient {
    let mut result = words(left);
    add_limbs(&mut result, &words(right));
    coefficient(result)
}

pub fn negate(value: Coefficient) -> Coefficient { coefficient(negated(words(value))) }

#[cfg(test)]
mod tests {
    use super::*;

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
