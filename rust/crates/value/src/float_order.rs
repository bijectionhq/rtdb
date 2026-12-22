//! The two relations of floating-point query values (`crate::scalar_order`).
//!
//! The key relation (`cmp_f64`) is total: negative zero precedes positive zero, and all NaNs compare equal and follow
//! positive infinity. The predicate relation (`ieee_f64`) is IEEE 754: the zeros are equal and a NaN is unordered.

use std::cmp::Ordering;

const SIGN: u64 = 1 << 63;

/// The binary64 order key reserved for NaNs.
pub const F64_NAN_KEY: u64 = u64::MAX;

/// The key relation: keys, groups, orders and extrema.
pub fn cmp_f64(left: f64, right: f64) -> Ordering {
    crate::scalar_order::floats(left.to_bits(), right.to_bits()).into()
}

/// The predicate relation: `None` when a NaN leaves the operands unordered.
pub fn ieee_f64(left: f64, right: f64) -> Option<Ordering> {
    crate::scalar_order::ieee(left.to_bits(), right.to_bits()).map(Ordering::from)
}

pub fn cmp_f32(left: f32, right: f32) -> Ordering {
    cmp_f64(f64::from(left), f64::from(right))
}

/// Encodes a binary64 value as an unsigned key ordered by [`cmp_f64`].
pub fn f64_key(value: f64) -> u64 { crate::float_bits::key(value.to_bits()) }

/// Decodes a binary64 order key, returning a canonical NaN for [`F64_NAN_KEY`].
pub fn f64_from_key(key: u64) -> f64 {
    if key == F64_NAN_KEY { return f64::NAN; }
    f64::from_bits(if key & SIGN == 0 { !key } else { key ^ SIGN })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn float_order_agrees_with_order_keys_and_preserves_signed_zero() {
        let ordered = [f64::NEG_INFINITY, -1.0, -0.0, 0.0, 1.0, f64::INFINITY, f64::NAN];
        for pair in ordered.windows(2) {
            assert_eq!(cmp_f64(pair[0], pair[1]), Ordering::Less);
            assert_eq!(cmp_f32(pair[0] as f32, pair[1] as f32), Ordering::Less);
        }
        for value in &ordered[..ordered.len() - 1] {
            assert_eq!(f64_from_key(f64_key(*value)).to_bits(), value.to_bits());
        }
        let negative_nan = f64::from_bits(0xfff0_0000_0000_0001);
        assert_eq!(cmp_f64(negative_nan, f64::NAN), Ordering::Equal);
        assert_eq!(cmp_f32(f32::from_bits(0xff80_0001), f32::NAN), Ordering::Equal);
        assert!(f64_from_key(f64_key(negative_nan)).is_nan());
    }
}
