//! The canonical order of floating-point query values (`crate::scalar_order`).
//!
//! It is total: negative zero precedes positive zero, and all NaNs compare equal and follow positive infinity.

use std::cmp::Ordering;

/// The key relation: predicates, keys, groups, orders and extrema.
pub fn cmp_f64(left: f64, right: f64) -> Ordering {
    crate::scalar_order::floats(left.to_bits(), right.to_bits()).into()
}

/// Encodes a binary64 value as an unsigned key ordered by [`cmp_f64`].
pub fn f64_key(value: f64) -> u64 { crate::float_bits::key(value.to_bits()) }

/// Decodes a binary64 order key. The key of the NaNs, `u64::MAX`, gives the quiet NaN.
pub fn f64_from_key(key: u64) -> f64 { f64::from_bits(crate::float_bits::from_key(key)) }

/// Decodes a word that [`f64_key`] wrote, and refuses every other word.
pub fn f64_from_written_key(word: u64) -> Option<f64> {
    let bits = crate::float_bits::from_written_key(word)?;
    Some(f64::from_bits(bits))
}

/// The word that keeps the bits of a NaN ([`crate::float_bits::retained`]).
pub fn f64_retained(value: f64) -> u64 { crate::float_bits::retained(value.to_bits()) }

/// Decodes a word that [`f64_retained`] wrote. Every word is one.
pub fn f64_from_retained(word: u64) -> Option<f64> { Some(f64::from_bits(crate::float_bits::from_retained(word))) }

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn float_order_agrees_with_order_keys_and_preserves_signed_zero() {
        let ordered = [f64::NEG_INFINITY, -1.0, -0.0, 0.0, 1.0, f64::INFINITY, f64::NAN];
        for pair in ordered.windows(2) {
            assert_eq!(cmp_f64(pair[0], pair[1]), Ordering::Less);
        }
        for value in &ordered[..ordered.len() - 1] {
            assert_eq!(f64_from_key(f64_key(*value)).to_bits(), value.to_bits());
        }
        let negative_nan = f64::from_bits(0xfff0_0000_0000_0001);
        assert_eq!(cmp_f64(negative_nan, f64::NAN), Ordering::Equal);
        assert!(f64_from_key(f64_key(negative_nan)).is_nan());
    }
}
