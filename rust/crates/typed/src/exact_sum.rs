//! The canonical floating sum.
//!
//! A floating sum is the exact real sum of its admitted signed multiset of
//! finite doubles and integers, rounded once to the nearest double with ties
//! to even. An exact zero is positive zero. A net NaN, or net positive and
//! negative infinities together, give NaN; otherwise a net infinity gives that
//! infinity, and a finite exact sum beyond the double range rounds to an
//! infinity. Row order, batching, page fragments and retraction order cannot
//! change the answer, so every strategy that folds the same multiset agrees.
//!
//! The state is a fixed-size two's complement fixed-point number whose least
//! significant bit weighs 2^-1074, the smallest subnormal. Weighted inputs are
//! added exactly. Nothing is allocated per input.

/// Bits: the largest double reaches bit 2098, a weight adds 63, and 2^64
/// additions add 64 more, plus a sign bit. 35 limbs hold 2240 bits.
const LIMBS: usize = 35;
/// Bit position of 2^0.
const UNIT: u32 = 1074;
const FRACTION: u64 = (1 << 52) - 1;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExactSum {
    limbs: [u64; LIMBS],
    nan: i128,
    positive_infinity: i128,
    negative_infinity: i128,
}

impl Default for ExactSum {
    fn default() -> Self {
        Self { limbs: [0; LIMBS], nan: 0, positive_infinity: 0, negative_infinity: 0 }
    }
}

impl ExactSum {
    /// Add `value` with a signed multiplicity. A negative weight retracts.
    pub fn add_float(&mut self, value: f64, weight: i64) {
        if weight == 0 { return; }
        let bits = value.to_bits();
        let exponent = ((bits >> 52) & 0x7ff) as u32;
        let fraction = bits & FRACTION;
        if exponent == 0x7ff {
            let count = if fraction != 0 {
                &mut self.nan
            } else if bits >> 63 == 0 {
                &mut self.positive_infinity
            } else {
                &mut self.negative_infinity
            };
            *count += i128::from(weight);
            return;
        }
        let (mantissa, position) = if exponent == 0 { (fraction, 0) } else { (fraction | 1 << 52, exponent - 1) };
        if mantissa == 0 { return; }
        let magnitude = i128::from(mantissa) * i128::from(weight);
        self.add_shifted(if bits >> 63 == 0 { magnitude } else { -magnitude }, position);
    }

    /// Add an exact integer, such as a signed integer subtotal.
    pub fn add_integer(&mut self, value: i128) {
        self.add_shifted(value, UNIT);
    }

    /// Add another exact sum, for example one fragment's state.
    pub fn merge(&mut self, other: &Self) {
        let mut carry = false;
        for (limb, addend) in self.limbs.iter_mut().zip(other.limbs) {
            let (sum, first) = limb.overflowing_add(addend);
            let (sum, second) = sum.overflowing_add(u64::from(carry));
            *limb = sum;
            carry = first || second;
        }
        self.nan += other.nan;
        self.positive_infinity += other.positive_infinity;
        self.negative_infinity += other.negative_infinity;
    }

    /// The canonical double for the current multiset.
    pub fn value(&self) -> f64 {
        if self.nan > 0 || (self.positive_infinity > 0 && self.negative_infinity > 0) { return f64::NAN; }
        if self.positive_infinity > 0 { return f64::INFINITY; }
        if self.negative_infinity > 0 { return f64::NEG_INFINITY; }
        let negative = self.limbs[LIMBS - 1] >> 63 == 1;
        let magnitude = if negative { negate(self.limbs) } else { self.limbs };
        let Some(top) = (0..LIMBS).rev().find(|&i| magnitude[i] != 0) else { return 0.0; };
        let high = top * 64 + 63 - magnitude[top].leading_zeros() as usize;
        let rounded = if high < 53 {
            // Subnormals and the lowest normal binade are exact at this scale.
            f64::from_bits(magnitude[0])
        } else {
            let shift = high - 52;
            let mut mantissa = window(&magnitude, shift) & ((1 << 53) - 1);
            let half = bit(&magnitude, shift - 1);
            if half && (mantissa & 1 == 1 || any_below(&magnitude, shift - 1)) { mantissa += 1; }
            let mut exponent = shift as u64 + 1;
            if mantissa == 1 << 53 {
                mantissa >>= 1;
                exponent += 1;
            }
            if exponent >= 0x7ff { f64::INFINITY } else { f64::from_bits(exponent << 52 | (mantissa & FRACTION)) }
        };
        if negative { -rounded } else { rounded }
    }

    fn add_shifted(&mut self, value: i128, position: u32) {
        if value == 0 { return; }
        let fill = if value < 0 { u64::MAX } else { 0 };
        let wide = [value as u64, (value >> 64) as u64, fill, fill];
        let offset = position % 64;
        let shifted = if offset == 0 { wide } else {
            [
                wide[0] << offset,
                wide[1] << offset | wide[0] >> (64 - offset),
                wide[2] << offset | wide[1] >> (64 - offset),
                wide[3] << offset | wide[2] >> (64 - offset),
            ]
        };
        let start = (position / 64) as usize;
        let mut carry = false;
        for (i, limb) in self.limbs.iter_mut().enumerate().skip(start) {
            let addend = shifted.get(i - start).copied().unwrap_or(fill);
            let (sum, first) = limb.overflowing_add(addend);
            let (sum, second) = sum.overflowing_add(u64::from(carry));
            *limb = sum;
            carry = first || second;
            // Beyond the shifted value, the sign fill plus carry is a no-op.
            if i - start >= 3 && (fill == u64::MAX) == carry { break; }
        }
    }
}

fn negate(limbs: [u64; LIMBS]) -> [u64; LIMBS] {
    let mut out = [0; LIMBS];
    let mut carry = true;
    for (out, limb) in out.iter_mut().zip(limbs) {
        let (sum, next) = (!limb).overflowing_add(u64::from(carry));
        *out = sum;
        carry = next;
    }
    out
}

/// The 64 bits starting at `position`.
fn window(limbs: &[u64; LIMBS], position: usize) -> u64 {
    let (index, offset) = (position / 64, position % 64);
    let low = u128::from(limbs[index]);
    let high = u128::from(limbs.get(index + 1).copied().unwrap_or(0));
    ((high << 64 | low) >> offset) as u64
}

fn bit(limbs: &[u64; LIMBS], position: usize) -> bool {
    limbs[position / 64] >> (position % 64) & 1 == 1
}

/// Whether any bit below `position` is set.
fn any_below(limbs: &[u64; LIMBS], position: usize) -> bool {
    let (index, offset) = (position / 64, position % 64);
    limbs[..index].iter().any(|&limb| limb != 0) || (offset > 0 && limbs[index] & ((1 << offset) - 1) != 0)
}

#[cfg(test)]
mod tests {
    use super::ExactSum;

    fn sum(values: &[(f64, i64)]) -> f64 {
        let mut exact = ExactSum::default();
        for &(value, weight) in values { exact.add_float(value, weight); }
        exact.value()
    }

    #[test]
    fn cancellation_is_exact_in_every_order() {
        for order in [[1e16, 1.0, -1e16], [1.0, 1e16, -1e16], [1e16, -1e16, 1.0]] {
            assert_eq!(sum(&order.map(|n| (n, 1))), 1.0);
        }
        assert_eq!(sum(&[(0.1, 1), (0.2, 1)]).to_bits(), (0.1f64 + 0.2).to_bits());
        assert_eq!(sum(&[(0.1, 3)]), 0.30000000000000004);
        assert_eq!(sum(&[(0.1, 10), (0.1, -10)]).to_bits(), 0.0f64.to_bits());
        assert_eq!(sum(&[(-0.0, 1)]).to_bits(), 0.0f64.to_bits());
    }

    #[test]
    fn retraction_and_fragments_match_the_remaining_multiset() {
        let values = [3.5e-300, -7.25, 1e308, f64::from_bits(1), -1e308, 6.0];
        let whole = sum(&values.map(|n| (n, 1)));
        let mut left = ExactSum::default();
        let mut right = ExactSum::default();
        for (i, n) in values.iter().enumerate() {
            if i % 2 == 0 { left.add_float(*n, 1) } else { right.add_float(*n, 1) }
        }
        left.add_float(42.0, 2);
        left.add_float(42.0, -2);
        left.merge(&right);
        assert_eq!(left.value().to_bits(), whole.to_bits());
        assert_eq!(whole, 6.0 - 7.25 + 3.5e-300);
    }

    #[test]
    fn rounding_ties_to_even_and_subnormals_are_exact() {
        let ulp = f64::EPSILON;
        assert_eq!(sum(&[(1.0, 1), (ulp / 2.0, 1)]), 1.0);
        assert_eq!(sum(&[(1.0 + ulp, 1), (ulp / 2.0, 1)]), 1.0 + 2.0 * ulp);
        assert_eq!(sum(&[(1.0, 1), (ulp / 2.0, 1), (f64::from_bits(1), 1)]), 1.0 + ulp);
        let tiny = f64::from_bits(1);
        assert_eq!(sum(&[(tiny, 3)]).to_bits(), 3);
        assert_eq!(sum(&[(f64::MIN_POSITIVE, 1), (-tiny, 1)]).to_bits(), f64::MIN_POSITIVE.to_bits() - 1);
    }

    #[test]
    fn integers_weights_and_nonfinite_inputs() {
        let mut exact = ExactSum::default();
        exact.add_integer(i128::from(i64::MAX));
        exact.add_float(0.5, -2);
        assert_eq!(exact.value(), i64::MAX as f64);
        assert_eq!(sum(&[(f64::MAX, 1), (f64::MAX, 1)]), f64::INFINITY);
        assert_eq!(sum(&[(f64::MAX, 2), (f64::MAX, -1)]), f64::MAX);
        assert_eq!(sum(&[(-f64::MAX, i64::MAX)]), f64::NEG_INFINITY);
        assert_eq!(sum(&[(f64::INFINITY, 1), (1.0, 1)]), f64::INFINITY);
        assert!(sum(&[(f64::INFINITY, 1), (f64::NEG_INFINITY, 1)]).is_nan());
        assert_eq!(sum(&[(f64::NAN, 1), (f64::NAN, -1), (2.0, 1)]), 2.0);
    }
}
