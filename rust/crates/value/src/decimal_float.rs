use num_bigint::BigInt;
use num_traits::{Signed, ToPrimitive, Zero};

#[path = "decimal_float_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod decimal_float_step;
#[path = "decimal_float_w35_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod decimal_float_w35_step;
use decimal_float_w35_step::Rounding;

/// Rounds a big-endian two's-complement coefficient times ten to the negated scale to binary64.
/// Underflow preserves the sign and overflow produces the matching infinity.
pub fn decimal_bytes_to_f64(coefficient: &[u8], scale: i32) -> f64 {
    decimal_parts_to_f64(BigInt::from_signed_bytes_be(coefficient), scale)
}

/// Rounds the same decimal once to binary32, which a step through binary64 would round twice.
#[allow(clippy::expect_used, reason = "The text is an integer and an exponent, which every float parser reads.")]
pub fn decimal_bytes_to_f32(coefficient: &[u8], scale: i32) -> f32 {
    let text = format!("{}e{}", BigInt::from_signed_bytes_be(coefficient), decimal_float_step::exponent(scale));
    text.parse().expect("an integer with an exponent is a number")
}

/// Rounds a signed 128-bit decimal coefficient times ten to the negated scale to binary64.
pub fn decimal_i128_to_f64(unscaled: i128, scale: u8) -> f64 {
    decimal_parts_to_f64(BigInt::from(unscaled), decimal_float_step::decimal_scale(scale))
}

#[allow(clippy::expect_used, reason = "The denominator is a power of ten, so the ratio always has a nearest binary64.")]
pub fn decimal_parts_to_f64(coefficient: BigInt, scale: i32) -> f64 {
    let negative = coefficient.is_negative();
    let power = decimal_float_step::power(scale);
    let rounding = decimal_float_w35_step::rounding(
        coefficient.is_zero(),
        decimal_float_step::overflows(scale),
        decimal_float_step::integer_scale(scale),
        decimal_float_step::underflows(power, coefficient.bits()),
    );
    match rounding {
        Rounding::Zero => 0.0,
        Rounding::Infinite => f64::from_bits(decimal_float_step::infinity_bits(negative)),
        Rounding::Whole => float_integer(&(coefficient * BigInt::from(10).pow(power))),
        Rounding::Vanishing => f64::from_bits(decimal_float_step::sign_bit(negative)),
        Rounding::Quotient => num_rational::BigRational::new_raw(coefficient, BigInt::from(10).pow(power))
            .to_f64().expect("a finite nonzero denominator defines a numeric quotient"),
    }
}

pub fn float_integer(value: &BigInt) -> f64 {
    value.to_f64().unwrap_or_else(|| f64::from_bits(decimal_float_step::infinity_bits(value.is_negative())))
}

#[test]
fn decimal_rounding_matches_binary64_parsing_at_extreme_scales() {
    let coefficients = [
        BigInt::from(0),
        BigInt::from(-1),
        BigInt::from(1),
        BigInt::from(5),
        BigInt::from(9_007_199_254_740_993_i64),
        (BigInt::from(1) << 255usize) - 1,
        -(BigInt::from(1) << 255usize),
    ];
    for coefficient in coefficients {
        for scale in [i32::MIN, -309, -308, -292, -1, 0, 1, 17, 308, 324, 325, 400, i32::MAX] {
            let expected = format!("{coefficient}e{}", -i64::from(scale)).parse::<f64>().unwrap();
            assert_eq!(decimal_bytes_to_f64(&coefficient.to_signed_bytes_be(), scale).to_bits(), expected.to_bits(),
                "{coefficient} at scale {scale}");
        }
    }
}
