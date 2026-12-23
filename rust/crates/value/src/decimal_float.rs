use num_bigint::BigInt;
use num_traits::{Signed, ToPrimitive, Zero};

/// Rounds a big-endian two's-complement coefficient times ten to the negated scale to binary64.
/// Underflow preserves the sign and overflow produces the matching infinity.
pub fn decimal_bytes_to_f64(coefficient: &[u8], scale: i32) -> f64 {
    decimal_parts_to_f64(BigInt::from_signed_bytes_be(coefficient), scale)
}

/// Rounds the same decimal once to binary32, which a step through binary64 would round twice.
#[allow(clippy::expect_used, reason = "The text is an integer and an exponent, which every float parser reads.")]
pub fn decimal_bytes_to_f32(coefficient: &[u8], scale: i32) -> f32 {
    let text = format!("{}e{}", BigInt::from_signed_bytes_be(coefficient), -i64::from(scale));
    text.parse().expect("an integer with an exponent is a number")
}

/// Rounds a signed 128-bit decimal coefficient times ten to the negated scale to binary64.
pub fn decimal_i128_to_f64(unscaled: i128, scale: u8) -> f64 {
    decimal_parts_to_f64(BigInt::from(unscaled), i32::from(scale))
}

#[allow(clippy::expect_used, reason = "The denominator is a power of ten, so the ratio always has a nearest binary64.")]
pub fn decimal_parts_to_f64(coefficient: BigInt, scale: i32) -> f64 {
    if coefficient.is_zero() {
        return 0.0;
    }
    let sign = if coefficient.is_negative() { -1.0 } else { 1.0 };
    if scale < -308 {
        return sign * f64::INFINITY;
    }
    if scale <= 0 {
        return float_integer(&(coefficient * BigInt::from(10).pow(scale.unsigned_abs())));
    }
    if u64::from(scale.unsigned_abs()) * 3 > coefficient.bits().saturating_add(1075) {
        return sign * 0.0;
    }
    let ratio = num_rational::BigRational::new_raw(coefficient, BigInt::from(10).pow(scale.unsigned_abs()));
    ratio.to_f64().expect("a finite nonzero denominator defines a numeric quotient")
}

pub fn float_integer(value: &BigInt) -> f64 { value.to_f64().unwrap_or_else(||if value.is_negative() { f64::NEG_INFINITY } else { f64::INFINITY }) }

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
