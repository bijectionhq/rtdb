//! `+ - *` over two decimals of at most 38 digits, as the typed profile computes them.
//!
//! A result keeps every fraction digit: a sum has the finer scale of the two, and a product the sum of both. One that has
//! more than 38 digits or places there is computed again from the operands without their trailing zeros, and loses its own
//! trailing zeros only where it has to. It never rounds, and what no decimal of 38 digits holds is refused.
//!
//! [`crate::decimal_row`] does the arithmetic, as it does for SQL, whose results have the scale that their plan names. Here
//! each step has to fit 128 bits. So a sum is refused also where an operand passes 128 bits at the common scale and the
//! other one would bring the sum back.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod decimal128_step;

use crate::{
    decimal_order,
    decimal_row::{self, DecimalFault, Exact},
    decimal_shape::DecimalShape,
};

/// The most digits of a decimal, and the most of them after the point.
pub const MAX_DIGITS: u8 = 38;

/// `unscaled / 10^scale`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Decimal {
    pub unscaled: i128,
    pub scale: u8,
}

/// Whether the coefficient has at most `precision` digits, of 1 to 38.
pub fn fits(unscaled: i128, precision: u8) -> bool {
    decimal128_step::precision_valid(precision, MAX_DIGITS) && unscaled.unsigned_abs() < 10_u128.pow(u32::from(precision))
}

/// `left + right`, or `left - right`.
pub fn total(left: Decimal, right: Decimal, subtract: bool) -> Option<Decimal> {
    settled(left, right, |left, right| {
        let scale = decimal128_step::common_scale(left.scale, right.scale);
        narrowed(decimal_row::total_of(at(left, scale)?, at(right, scale)?, subtract, shape(scale)), scale)
    })
}

/// `left * right`.
pub fn product(left: Decimal, right: Decimal) -> Option<Decimal> {
    settled(left, right, |left, right| {
        let scale = left.scale.checked_add(right.scale)?;
        narrowed(decimal_row::product_of(at(left, left.scale)?, at(right, right.scale)?, shape(scale)), scale)
    })
}

fn settled(left: Decimal, right: Decimal, compute: impl Fn(Decimal, Decimal) -> Option<Decimal>) -> Option<Decimal> {
    if let Some(result) = compute(left, right).and_then(held) {
        return Some(result);
    }
    let result = compute(reduced(left), reduced(right))?;
    held(result).or_else(|| held(reduced(result)))
}

fn held(value: Decimal) -> Option<Decimal> {
    decimal128_step::decimal_fits(value.scale, MAX_DIGITS, fits(value.unscaled, MAX_DIGITS)).then_some(value)
}

fn reduced(value: Decimal) -> Decimal {
    let (unscaled, scale) = decimal_order::reduced(value.unscaled, value.scale);
    Decimal { unscaled, scale }
}

/// Whatever 128 bits hold: 39 digits are more than that.
fn shape(scale: u8) -> DecimalShape { DecimalShape { precision: 39, scale: i32::from(scale), bit_width: 128 } }

/// The value at a scale that is not coarser, where 128 bits hold its coefficient.
fn at(value: Decimal, scale: u8) -> Option<Exact> {
    let sign = (value.unscaled >> 127) as u64;
    let limbs = [value.unscaled as u64, (value.unscaled >> 64) as u64, sign, sign];
    let limbs = decimal_row::at_more_places(limbs, i64::from(scale) - i64::from(value.scale))?;
    decimal_row::fits(limbs, 128).then_some(Exact { limbs, scale: i32::from(scale) })
}

fn narrowed(result: Result<[u64; 4], DecimalFault>, scale: u8) -> Option<Decimal> {
    let [low, high, ..] = result.ok()?;
    Some(Decimal { unscaled: ((u128::from(high) << 64) | u128::from(low)) as i128, scale })
}

#[cfg(test)]
mod tests {
    use super::*;

    const NINES: i128 = 10_i128.pow(38) - 1;

    fn decimal(unscaled: i128, scale: u8) -> Decimal { Decimal { unscaled, scale } }

    #[test]
    fn a_result_keeps_every_fraction_digit() {
        assert_eq!(total(decimal(1250, 2), decimal(-5, 1), false), Some(decimal(1200, 2)));
        assert_eq!(total(decimal(1250, 2), decimal(5, 3), true), Some(decimal(12495, 3)));
        assert_eq!(product(decimal(-1250, 2), decimal(20, 1)), Some(decimal(-25_000, 3)));
        assert_eq!(total(decimal(-1, 0), decimal(1, 0), false), Some(decimal(0, 0)));
        for sign in [1, -1] { assert_eq!(total(decimal(sign * NINES, 38), decimal(0, 0), false), Some(decimal(sign * NINES, 38))); }
    }

    #[test]
    fn a_long_result_drops_only_the_zeros_that_it_has_to() {
        // 1.5 * 2 at 40 places.
        assert_eq!(product(decimal(15 * 10_i128.pow(19), 20), decimal(2 * 10_i128.pow(20), 20)), Some(decimal(30, 1)));
        // 1 at 30 places beside 100000000 at 10.
        assert_eq!(total(decimal(10_i128.pow(30), 30), decimal(10_i128.pow(18), 10), false), Some(decimal(100_000_001, 0)));
        // 39 digits, of which the last is a zero.
        assert_eq!(total(decimal(NINES, 1), decimal(1, 1), false), Some(decimal(10_i128.pow(37), 0)));
    }

    #[test]
    fn what_38_digits_do_not_hold_is_refused() {
        assert_eq!(total(decimal(NINES, 0), decimal(1, 0), false), None);
        assert_eq!(total(decimal(-NINES, 0), decimal(1, 0), true), None);
        assert_eq!(product(decimal(1, 20), decimal(1, 20)), None);
        assert_eq!(product(decimal(NINES, 0), decimal(NINES, 0)), None);
        assert_eq!(total(decimal(1, 38), decimal(1, 0), false), None);
    }

    /// The typed profile gives each step 128 bits.
    #[test]
    fn an_operand_past_128_bits_at_the_common_scale_refuses_the_sum() {
        let (long, short) = (decimal(175 * 10_i128.pow(35), 0), decimal(-9 * 10_i128.pow(37) - 1, 1));
        assert_eq!(total(long, short, false), None);
    }

    #[test]
    fn a_precision_is_1_to_38_digits() {
        assert!(fits(NINES, 38) && fits(-NINES, 38) && fits(9, 1));
        assert!(!fits(10, 1) && !fits(NINES + 1, 38) && !fits(i128::MIN, 38));
        assert!(!fits(0, 0) && !fits(0, 39));
    }
}
