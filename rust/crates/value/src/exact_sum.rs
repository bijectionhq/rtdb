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
//!
//! [`LinearSum`] is the one state behind every count-weighted sum and average:
//! typed reads, their section fragments, maintained groups and SQL aggregates.
//! It is exact under any order, batching and retraction, and a surface narrows
//! its [`Total`] once, at the end, never per addition.

use num_bigint::BigUint;
use num_traits::{ToPrimitive, Zero};
use std::cmp::Ordering;

/// Bits: the largest double reaches bit 2098, a weight adds 63, and 2^64
/// additions add 64 more, plus a sign bit. 35 limbs hold 2240 bits.
const LIMBS: usize = 35;
/// Limbs for [`DecimalSum`]: 384 signed two's-complement bits hold every sum of
/// up to 2^63 38-digit decimals aligned to fixed scale 38 (`< 2^316`) with 67
/// bits of headroom.
const DEC_LIMBS: usize = 6;
/// Fixed internal fractional scale of [`DecimalSum`] (matches max decimal scale).
const DEC_SCALE: u8 = 38;
/// Bit position of 2^0.
const UNIT: u32 = 1074;
const FRACTION: u64 = (1 << 52) - 1;

/// The most bytes [`ExactSum::text`] holds: a sign, 16 digits a limb, and an exponent of at most four digits with its
/// separator and sign. Also bounds [`DecimalSum::exact_text`] (at most 120 bytes).
pub const EXACT_TEXT_BYTES: usize = 1 + LIMBS * 16 + 6;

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

    /// Whether no NaN or infinity was retracted more often than it was added.
    /// [`Self::value`] answers only for such a multiset.
    pub fn is_multiset(&self) -> bool {
        self.nan >= 0 && self.positive_infinity >= 0 && self.negative_infinity >= 0
    }

    /// The canonical double for the current multiset.
    pub fn value(&self) -> f64 {
        if self.nan > 0 || (self.positive_infinity > 0 && self.negative_infinity > 0) { return f64::NAN; }
        if self.positive_infinity > 0 { return f64::INFINITY; }
        if self.negative_infinity > 0 { return f64::NEG_INFINITY; }
        let negative = self.limbs[LIMBS - 1] >> 63 == 1;
        let magnitude = if negative { negate_limbs(self.limbs) } else { self.limbs };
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

    /// The exact quotient `self / divisor` for a positive integer `divisor`,
    /// rounded once to the nearest binary64 with ties to even. Avoids double
    /// rounding when `|self| > 2^53` and keeps finite means when `|self| > f64::MAX`.
    pub fn divide_u128(&self, divisor: u128) -> f64 {
        if divisor == 0 || self.nan > 0 || (self.positive_infinity > 0 && self.negative_infinity > 0) {
            return f64::NAN;
        }
        if self.positive_infinity > 0 { return f64::INFINITY; }
        if self.negative_infinity > 0 { return f64::NEG_INFINITY; }
        let negative = self.limbs[LIMBS - 1] >> 63 == 1;
        let magnitude = if negative { negate_limbs(self.limbs) } else { self.limbs };
        if magnitude.iter().all(|&limb| limb == 0) { return 0.0; }
        let numer = limbs_to_biguint(magnitude);
        round_ratio_to_f64(&numer, &BigUint::from(divisor), -i64::from(UNIT), negative)
    }

    /// The canonical text of the exact sum: `nan`, `inf`, `-inf`, or `[-]<hex>@<exponent>` for the integer `<hex>` times
    /// `2^<exponent>`, the integer odd, or `0@0`. Two states that answer the same real sum have the same text, and a
    /// reader composes sums by adding these integers, so nothing rounds before the end. At most [`EXACT_TEXT_BYTES`].
    pub fn text(&self) -> String {
        if self.nan > 0 || (self.positive_infinity > 0 && self.negative_infinity > 0) { return "nan".to_owned(); }
        if self.positive_infinity > 0 { return "inf".to_owned(); }
        if self.negative_infinity > 0 { return "-inf".to_owned(); }
        let negative = self.limbs[LIMBS - 1] >> 63 == 1;
        let magnitude = if negative { negate_limbs(self.limbs) } else { self.limbs };
        let Some(bottom) = (0..LIMBS).find(|&i| magnitude[i] != 0) else { return "0@0".to_owned(); };
        let low = bottom * 64 + magnitude[bottom].trailing_zeros() as usize;
        let top = (0..LIMBS).rev().find(|&i| magnitude[i] != 0).expect("the lowest nonzero limb was just found");
        let high = top * 64 + 63 - magnitude[top].leading_zeros() as usize;
        let mut text = if negative { "-".to_owned() } else { String::new() };
        // Every window starts at or below the highest set bit, so it is in range.
        let mut digits = (0..=(high - low) / 64).rev().map(|limb| window(&magnitude, low + limb * 64));
        if let Some(first) = digits.next() { text.push_str(&format!("{first:x}")); }
        for limb in digits { text.push_str(&format!("{limb:016x}")); }
        text.push_str(&format!("@{}", low as i64 - i64::from(UNIT)));
        text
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

fn negate_limbs<const N: usize>(limbs: [u64; N]) -> [u64; N] {
    let mut out = [0; N];
    let mut carry = true;
    for (out, limb) in out.iter_mut().zip(limbs) {
        let (sum, next) = (!limb).overflowing_add(u64::from(carry));
        *out = sum;
        carry = next;
    }
    out
}

fn limbs_to_biguint<const N: usize>(limbs: [u64; N]) -> BigUint {
    let mut bytes = Vec::with_capacity(N * 8);
    for limb in limbs {
        bytes.extend_from_slice(&limb.to_le_bytes());
    }
    BigUint::from_bytes_le(&bytes)
}

fn mul_u128(a: u128, b: u128) -> [u64; 4] {
    let (a0, a1) = (a as u64 as u128, (a >> 64) as u64 as u128);
    let (b0, b1) = (b as u64 as u128, (b >> 64) as u64 as u128);
    let p00 = a0 * b0;
    let p01 = a0 * b1;
    let p10 = a1 * b0;
    let p11 = a1 * b1;
    let mid = (p00 >> 64) + (p01 as u64 as u128) + (p10 as u64 as u128);
    let hi = p11 + (p01 >> 64) + (p10 >> 64) + (mid >> 64);
    [p00 as u64, mid as u64, hi as u64, (hi >> 64) as u64]
}

/// Round `(-1)^negative * (numer / denom) * 2^exp` once to the nearest IEEE-754
/// binary64 (ties to even), for positive `numer` and `denom`.
pub fn round_ratio_to_f64(numer: &BigUint, denom: &BigUint, exp: i64, negative: bool) -> f64 {
    if numer.is_zero() {
        return 0.0;
    }
    let bp = numer.bits() as i64;
    let bq = denom.bits() as i64;
    let diff = bp - bq;
    let ge = if diff >= 0 {
        *numer >= (denom << (diff as usize))
    } else {
        (numer << ((-diff) as usize)) >= *denom
    };
    let k = if ge { diff } else { diff - 1 };
    let e = exp + k;
    if e > 1023 {
        return if negative { f64::NEG_INFINITY } else { f64::INFINITY };
    }
    if e < -1075 {
        return if negative { -0.0 } else { 0.0 };
    }
    let lowest = (e - 52).max(-1074);
    if lowest > 971 {
        return if negative { f64::NEG_INFINITY } else { f64::INFINITY };
    }
    let shift = exp - lowest;
    let (quot, rem, den) = if shift >= 0 {
        let shifted = numer << (shift as usize);
        let q = &shifted / denom;
        let r = &shifted % denom;
        (q, r, denom.clone())
    } else {
        let shifted_den = denom << ((-shift) as usize);
        let q = numer / &shifted_den;
        let r = numer % &shifted_den;
        (q, r, shifted_den)
    };
    let mut kept = quot.to_u64().expect("rounded binary64 significand fits in u64");
    let twice_rem = &rem << 1usize;
    match twice_rem.cmp(&den) {
        Ordering::Greater => kept += 1,
        Ordering::Equal if kept & 1 == 1 => kept += 1,
        _ => {}
    }
    if kept == 0 {
        return if negative { -0.0 } else { 0.0 };
    }
    let bits = (((lowest + 1074) as u64) << 52) + kept;
    let rounded = f64::from_bits(bits);
    if negative { -rounded } else { rounded }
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

/// One exact linear measure: the signed multiset of non-null integer and
/// floating contributors to a sum or an average.
///
/// The integer part is an i128 that wraps. Wrapping is exact whenever the true
/// sum fits, and the P-legal premise guarantees that it does: the absolute
/// multiplicities folded into one state total below 2^63, so the integer part
/// stays below 2^126 in magnitude (Phase 1J
/// `RelationalMaintenance.int64_sum_exact`). Signed intermediate differences
/// are therefore never refused. The floating part is an [`ExactSum`],
/// allocated on the first floating contributor.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LinearSum {
    contributors: i128,
    floats: i128,
    integer: i128,
    fraction: Option<Box<ExactSum>>,
}

/// A linear measure's exact value before its surface narrows it.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Total {
    /// No net non-null contributors: the sum and average are null, never zero.
    Empty,
    /// Only integer contributors remain: their exact sum.
    Integer(i128),
    /// At least one floating contributor remains: the exact sum of every
    /// contributor, integers included, rounded once.
    Float(f64),
}

impl LinearSum {
    /// An integer-only state from an exact sum and its net contributor count,
    /// for example a vectorized partial.
    pub fn integers(sum: i128, contributors: i128) -> Self {
        Self { contributors, floats: 0, integer: sum, fraction: None }
    }

    /// Add an integer contributor with a signed multiplicity.
    pub fn add_integer(&mut self, value: i64, weight: i64) {
        self.contributors = self.contributors.wrapping_add(i128::from(weight));
        self.integer = self.integer.wrapping_add(i128::from(value) * i128::from(weight));
    }

    /// Add a floating contributor with a signed multiplicity.
    pub fn add_float(&mut self, value: f64, weight: i64) {
        self.contributors = self.contributors.wrapping_add(i128::from(weight));
        self.floats = self.floats.wrapping_add(i128::from(weight));
        self.fraction.get_or_insert_with(Default::default).add_float(value, weight);
    }

    /// Add another state, for example one partition's or one page's.
    pub fn merge(&mut self, other: &Self) {
        self.contributors = self.contributors.wrapping_add(other.contributors);
        self.floats = self.floats.wrapping_add(other.floats);
        self.integer = self.integer.wrapping_add(other.integer);
        if let Some(other) = &other.fraction {
            self.fraction.get_or_insert_with(Default::default).merge(other);
        }
    }

    /// The net count of non-null contributors.
    pub fn contributors(&self) -> i128 { self.contributors }

    /// Whether the integer, floating, NaN and infinity contributor counts
    /// are all non-negative, as every admitted multiset's are. A state that
    /// takes signed changes refuses the change that breaks this.
    pub fn is_multiset(&self) -> bool {
        self.floats >= 0 && self.contributors >= self.floats && self.fraction.as_ref().is_none_or(|fraction| fraction.is_multiset())
    }

    /// The measure's exact value: NULL with no net contributor, else the exact integer sum or, with a net floating
    /// contributor, the exact sum of every contributor rounded once. The integer rule is verified
    /// `sum_total::integer_total` (Lean `Aggregates.measured`, `sum_measured`).
    pub fn total(&self) -> Total {
        match &self.fraction {
            // With no net floating contributor the retracted floats cancel exactly.
            Some(fraction) if self.contributors != 0 && self.floats != 0 => {
                let mut exact = (**fraction).clone();
                exact.add_integer(self.integer);
                Total::Float(exact.value())
            }
            _ => crate::sum_total::integer_total(self.contributors, self.integer).map_or(Total::Empty, Total::Integer),
        }
    }

    /// The canonical text of the exact sum of every contributor, integers included ([`ExactSum::text`]): `None` when empty.
    /// Unlike [`Self::total`] it never leaves the representable range.
    pub fn exact_text(&self) -> Option<String> {
        if self.contributors == 0 { return None; }
        let mut exact = self.fraction.as_deref().filter(|_| self.floats != 0).cloned().unwrap_or_default();
        exact.add_integer(self.integer);
        Some(exact.text())
    }

    /// The exact average `sum / contributors`, rounded once to the nearest
    /// binary64 with ties to even: null when empty. Avoids double rounding when
    /// `|sum| > 2^53` and keeps finite means when `|sum| > f64::MAX`.
    pub fn average(&self) -> Option<f64> {
        if self.contributors == 0 { return None; }
        let divisor = self.contributors.unsigned_abs();
        let neg_divisor = self.contributors < 0;
        match &self.fraction {
            // With no net floating contributor the retracted floats cancel exactly.
            Some(fraction) if self.floats != 0 => {
                let mut exact = (**fraction).clone();
                exact.add_integer(self.integer);
                let q = exact.divide_u128(divisor);
                Some(if neg_divisor { -q } else { q })
            }
            _ => {
                if self.integer == 0 { return Some(0.0); }
                let negative = (self.integer < 0) ^ neg_divisor;
                Some(round_ratio_to_f64(&BigUint::from(self.integer.unsigned_abs()), &BigUint::from(divisor), 0, negative))
            }
        }
    }

    /// Heap bytes held beyond the inline state.
    pub fn retained_bytes(&self) -> usize {
        self.fraction.as_ref().map_or(0, |_| std::mem::size_of::<ExactSum>())
    }
}

/// Exact fixed-width base-10 decimal accumulator for series buckets and rollups.
///
/// Every admitted 38-digit decimal (`scale ∈ 0..=38`, `|unscaled| < 10^38`) is
/// aligned once to fixed scale 38 (`unscaled * 10^(38 - scale) < 2^253`) and
/// accumulated in 384-bit two's-complement arithmetic (`[u64; 6]`). Sums compose
/// identically under any grouping or order, never allocate per sample, and check
/// the 38-digit decimal bound only when narrowing to a finished `Decimal`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DecimalSum {
    contributors: u64,
    limbs: [u64; DEC_LIMBS],
}

impl DecimalSum {
    /// Add one 38-digit decimal (`scale <= 38`).
    pub fn add_decimal(&mut self, unscaled: i128, scale: u8) {
        debug_assert!(scale <= DEC_SCALE);
        self.contributors = self.contributors.saturating_add(1);
        if unscaled == 0 { return; }
        let factor = 10_u128.pow(u32::from(DEC_SCALE - scale));
        let prod = mul_u128(unscaled.unsigned_abs(), factor);
        let mut addend = [prod[0], prod[1], prod[2], prod[3], 0, 0];
        if unscaled < 0 {
            addend = negate_limbs(addend);
        }
        self.add_limbs(addend);
    }

    /// Merge another decimal sum.
    pub fn merge(&mut self, other: &Self) {
        self.contributors = self.contributors.saturating_add(other.contributors);
        self.add_limbs(other.limbs);
    }

    fn add_limbs(&mut self, addend: [u64; DEC_LIMBS]) {
        let mut carry = false;
        for (limb, rhs) in self.limbs.iter_mut().zip(addend) {
            let (sum, first) = limb.overflowing_add(rhs);
            let (sum, second) = sum.overflowing_add(u64::from(carry));
            *limb = sum;
            carry = first || second;
        }
    }

    pub fn contributors(&self) -> u64 { self.contributors }

    pub fn is_empty(&self) -> bool { self.contributors == 0 }

    /// Canonical exact base-10 text prefixed with `"d:"` (`"d:0"`, `"d:1.5"`,
    /// `"d:-0.005"`), `None` when empty. Unbounded by 38 digits so panes compose
    /// before narrowing; at most 120 bytes (`<= EXACT_TEXT_BYTES`).
    pub fn exact_text(&self) -> Option<String> {
        if self.contributors == 0 { return None; }
        let negative = self.limbs[DEC_LIMBS - 1] >> 63 == 1;
        let magnitude = if negative { negate_limbs(self.limbs) } else { self.limbs };
        if magnitude.iter().all(|&limb| limb == 0) {
            return Some("d:0".to_owned());
        }
        let digits = limbs_to_biguint(magnitude).to_str_radix(10);
        let scale = usize::from(DEC_SCALE);
        let padded = if digits.len() <= scale {
            format!("{}{digits}", "0".repeat(scale + 1 - digits.len()))
        } else {
            digits
        };
        let split = padded.len() - scale;
        let whole = &padded[..split];
        let frac = padded[split..].trim_end_matches('0');
        let sign = if negative { "-" } else { "" };
        if frac.is_empty() {
            Some(format!("d:{sign}{whole}"))
        } else {
            Some(format!("d:{sign}{whole}.{frac}"))
        }
    }

    /// Narrow the exact sum to a canonical 38-digit decimal `(unscaled, scale)`
    /// with trailing fractional zeros removed. Returns `None` when empty or
    /// outside 38 digits.
    pub fn to_decimal_128(&self) -> Option<(i128, u8)> {
        if self.contributors == 0 { return None; }
        let negative = self.limbs[DEC_LIMBS - 1] >> 63 == 1;
        let magnitude = if negative { negate_limbs(self.limbs) } else { self.limbs };
        if magnitude.iter().all(|&limb| limb == 0) {
            return Some((0, 0));
        }
        let digits = limbs_to_biguint(magnitude).to_str_radix(10);
        let trailing = digits.len() - digits.trim_end_matches('0').len();
        let removable = trailing.min(usize::from(DEC_SCALE));
        let reduced = &digits[..digits.len() - removable];
        if reduced.len() > usize::from(DEC_SCALE) {
            return None;
        }
        let abs = reduced.parse::<u128>().ok()?;
        let coeff = i128::try_from(abs).ok()?;
        let signed = if negative { -coeff } else { coeff };
        Some((signed, DEC_SCALE - removable as u8))
    }

    /// The exact mean rounded once to IEEE-754 binary64 (ties to even), or `None` when empty.
    pub fn average_f64(&self) -> Option<f64> {
        decimal_mean(self.limbs, DEC_SCALE, self.contributors)
    }
}

/// The mean of `count` decimals whose exact sum is the two's-complement integer `sum` in units of `10^-scale`,
/// rounded once to IEEE-754 binary64 (ties to even), or `None` without a contributor. `scale` is at most 38.
pub fn decimal_mean(sum: [u64; DEC_LIMBS], scale: u8, count: u64) -> Option<f64> {
    debug_assert!(scale <= DEC_SCALE);
    if count == 0 { return None; }
    let negative = sum[DEC_LIMBS - 1] >> 63 == 1;
    let magnitude = if negative { negate_limbs(sum) } else { sum };
    if magnitude.iter().all(|&limb| limb == 0) {
        return Some(0.0);
    }
    let numer = limbs_to_biguint(magnitude);
    let denom = BigUint::from(count) * BigUint::from(10_u128.pow(u32::from(scale)));
    Some(round_ratio_to_f64(&numer, &denom, 0, negative))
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

    #[test]
    fn linear_sums_are_null_only_without_contributors_and_never_refuse_intermediates() {
        use super::{LinearSum, Total};
        let mut sum = LinearSum::default();
        assert_eq!(sum.total(), Total::Empty);
        sum.add_integer(5, 1);
        sum.add_integer(-5, 1);
        assert_eq!(sum.total(), Total::Integer(0));
        sum.add_integer(5, -1);
        sum.add_integer(-5, -1);
        assert_eq!(sum.total(), Total::Empty);
        for order in [[i64::MAX, 1, -1], [1, i64::MAX, -1], [-1, 1, i64::MAX]] {
            let mut sum = LinearSum::default();
            for n in order { sum.add_integer(n, 1); }
            assert_eq!(sum.total(), Total::Integer(i128::from(i64::MAX)));
        }
        let mut wide = LinearSum::default();
        wide.add_integer(i64::MAX, 2);
        assert_eq!(wide.total(), Total::Integer(2 * i128::from(i64::MAX)));
        assert_eq!(wide.average(), Some(i64::MAX as f64));
    }

    #[test]
    fn linear_sums_merge_like_one_fold_and_retract_floats_exactly() {
        use super::{LinearSum, Total};
        let mut whole = LinearSum::default();
        let mut left = LinearSum::default();
        let mut right = LinearSum::default();
        for (i, (n, f)) in [(3, 0.1), (-7, 1e16), (11, -1e16)].into_iter().enumerate() {
            whole.add_integer(n, 1);
            whole.add_float(f, 1);
            let part = if i % 2 == 0 { &mut left } else { &mut right };
            part.add_integer(n, 1);
            part.add_float(f, 1);
        }
        left.merge(&right);
        assert_eq!(left, whole);
        assert_eq!(whole.total(), Total::Float(7.1));
        whole.add_float(0.1, -1);
        whole.add_float(1e16, -1);
        whole.add_float(-1e16, -1);
        assert_eq!(whole.total(), Total::Integer(7));
        assert_eq!(whole.average(), Some(7.0 / 3.0));
    }

    #[test]
    fn exact_text_is_canonical_and_never_rounds_or_overflows() {
        use super::{EXACT_TEXT_BYTES, LinearSum};
        let text = |values: &[f64]| {
            let mut exact = ExactSum::default();
            for &value in values { exact.add_float(value, 1); }
            let text = exact.text();
            assert!(text.len() <= EXACT_TEXT_BYTES);
            text
        };
        assert_eq!(text(&[]), "0@0");
        assert_eq!(text(&[1.5, -1.5]), "0@0");
        assert_eq!(text(&[20.0]), "5@2");
        assert_eq!(text(&[-0.75]), "-3@-2");
        assert_eq!(text(&[f64::from_bits(1)]), "1@-1074");
        // 2^1024 is past the largest double and still exact.
        assert_eq!(text(&[2f64.powi(1023), 2f64.powi(1023)]), "1@1024");
        // 2^64 + 1 spans two limbs, whose lower digits keep their zeros.
        assert_eq!(text(&[2f64.powi(64), 1.0]), "10000000000000001@0");
        assert_eq!(text(&[1e16, 1.0, -1e16]), text(&[1.0]));
        assert_eq!(text(&[f64::INFINITY, 1.0]), "inf");
        assert_eq!(text(&[f64::NEG_INFINITY]), "-inf");
        assert_eq!(text(&[f64::INFINITY, f64::NEG_INFINITY]), "nan");
        assert!(text(&[f64::MAX, f64::from_bits(1)]).len() > 500);

        let mut sum = LinearSum::default();
        assert_eq!(sum.exact_text(), None);
        sum.add_integer(i64::MAX, 2);
        assert_eq!(sum.exact_text().as_deref(), Some("7fffffffffffffff@1"));
        sum.add_float(0.5, 1);
        sum.add_float(0.5, -1);
        assert_eq!(sum.exact_text().as_deref(), Some("7fffffffffffffff@1"));
    }

    #[test]
    fn a_special_retracted_beyond_its_insertions_is_not_a_multiset() {
        use super::LinearSum;
        let mut sum = LinearSum::default();
        sum.add_float(1.0, 2);
        assert!(sum.is_multiset());
        // The floating count stays positive, so only the NaN count can tell.
        sum.add_float(f64::NAN, -1);
        assert!(!sum.is_multiset());
        sum.add_float(f64::NAN, 1);
        assert!(sum.is_multiset());
        sum.add_float(f64::NEG_INFINITY, -1);
        assert!(!sum.is_multiset());
    }

    #[test]
    fn average_avoids_double_rounding_and_keeps_finite_mean_past_f64_max() {
        use super::LinearSum;
        // 3 * (2^53 + 2) is not exact in f64; rounding sum before dividing by 3 gives 2^53 + 4.
        let value = (1_i64 << 53) + 2;
        let mut triple = LinearSum::default();
        triple.add_integer(value, 3);
        assert_eq!(triple.average(), Some(value as f64));

        // 2^53 + 1 repeated 3 times: exact quotient is 2^53 + 1, rounded once ties-to-even is 2^53.
        let odd = (1_i64 << 53) + 1;
        let mut odd_triple = LinearSum::default();
        odd_triple.add_integer(odd, 3);
        assert_eq!(odd_triple.average(), Some((1_i64 << 53) as f64));

        // Two finite f64::MAX values sum past f64::MAX, yet their mean is exactly f64::MAX.
        let mut big = LinearSum::default();
        big.add_float(f64::MAX, 2);
        assert_eq!(big.total(), super::Total::Float(f64::INFINITY));
        assert_eq!(big.average(), Some(f64::MAX));

        // Signed int64 extremes average exactly without wrapping.
        let mut min_pair = LinearSum::default();
        min_pair.add_integer(i64::MIN, 2);
        assert_eq!(min_pair.average(), Some(i64::MIN as f64));
    }

    #[test]
    fn decimal_sum_aligns_scales_cancels_across_panes_and_checks_38_digit_bounds() {
        use super::{DecimalSum, EXACT_TEXT_BYTES};
        let mut sum = DecimalSum::default();
        assert_eq!(sum.exact_text(), None);
        assert_eq!(sum.to_decimal_128(), None);
        assert_eq!(sum.average_f64(), None);

        sum.add_decimal(15, 1);    // 1.5
        sum.add_decimal(150, 2);   // 1.50
        sum.add_decimal(5, 3);     // 0.005
        sum.add_decimal(-5, 3);    // -0.005
        assert_eq!(sum.exact_text().as_deref(), Some("d:3"));
        assert_eq!(sum.to_decimal_128(), Some((3, 0)));
        assert_eq!(sum.average_f64(), Some(0.75));

        // 38-digit overflow in partial panes cancels back into 38 digits after merge.
        let max38 = 10_i128.pow(38) - 1;
        let mut left = DecimalSum::default();
        left.add_decimal(max38, 0);
        left.add_decimal(max38, 0);
        assert_eq!(left.to_decimal_128(), None);
        let text = left.exact_text().unwrap();
        assert!(text.len() <= EXACT_TEXT_BYTES);
        assert!(text.starts_with("d:"));

        let mut right = DecimalSum::default();
        right.add_decimal(-max38, 0);
        left.merge(&right);
        assert_eq!(left.to_decimal_128(), Some((max38, 0)));
        assert_eq!(left.exact_text(), Some(format!("d:{max38}")));
    }
}
