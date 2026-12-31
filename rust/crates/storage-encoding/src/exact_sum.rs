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
//! added exactly. Nothing is allocated per input. The states and their steps are in `state.rs`, which Verus reads.
//!
//! [`LinearSum`] is the one state behind every count-weighted sum and average:
//! typed reads, their section fragments, maintained groups and SQL aggregates.
//! It is exact under any order, batching and retraction, and a surface narrows
//! its [`Total`] once, at the end, never per addition.

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
#[path = "exact_sum/answer.rs"]
mod answer;
#[path = "exact_sum/coefficient.rs"]
pub mod coefficient;
#[path = "exact_sum/coefficient_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod coefficient_step;
#[path = "exact_sum/coefficients.rs"]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod coefficients;
#[path = "exact_sum/decimal_words.rs"]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod decimal_words;
#[path = "exact_sum/digits.rs"]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod digits;
#[path = "exact_sum/exact_sum_w29_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod exact_sum_w29_step;
#[path = "exact_sum/magnitude.rs"]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod magnitude;
#[path = "exact_sum/nearest.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod nearest;
#[path = "exact_sum/product.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod product;
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
#[path = "exact_sum/ratio.rs"]
mod ratio;
#[path = "exact_sum/state.rs"]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod state;
#[path = "exact_sum/sum_step.rs"]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod sum_step;
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
#[path = "exact_sum/wide.rs"]
mod wide;

pub use coefficients::CoefficientSum;
pub use state::{ExactSum, LinearSum};
#[cfg(verus_keep_ghost)]
pub use state::{Tally, a_state_counts_its_rows};
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use answer::Chosen;
use magnitude::negated;
use state::{LIMBS, UNIT};
use exact_sum_w29_step as digit_step;
use sum_step::SpecialText;

use std::borrow::Cow;

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use num_bigint::BigUint;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Limbs for [`DecimalSum`]: 384 signed two's-complement bits hold every sum of
/// up to 2^63 38-digit decimals aligned to fixed scale 38 (`< 2^316`) with 67
/// bits of headroom.
#[cfg_attr(verus_keep_ghost, verus_verify)]
const DEC_LIMBS: usize = 6;
/// Fixed internal fractional scale of [`DecimalSum`] (matches max decimal scale).
#[cfg_attr(verus_keep_ghost, verus_verify)]
const DEC_SCALE: u8 = 38;

/// The most bytes [`ExactSum::text`] holds: a sign, 16 digits a limb, and an exponent of at most four digits with its
/// separator and sign. Also bounds [`DecimalSum::exact_text`] (at most 120 bytes).
pub const EXACT_TEXT_BYTES: usize = 1 + LIMBS * 16 + 6;

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for ExactSum {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.stands(Tally::none())))]
    fn default() -> Self { Self::zero() }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for LinearSum {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.stands(Tally::none()), !out.split()))]
    fn default() -> Self { LinearSum::empty() }
}

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl ExactSum {
    /// Add `value` with a signed multiplicity. A negative weight retracts.
    pub fn add_float(&mut self, value: f64, weight: i64) {
        self.add_float_by(value, weight, f64::to_bits);
    }

    /// The canonical double for the current multiset.
    pub fn value(&self) -> f64 { f64::from_bits(self.bits()) }

    /// The canonical text of the exact sum: `nan`, `inf`, `-inf`, or `[-]<hex>@<exponent>` for the integer `<hex>` times
    /// `2^<exponent>`, the integer odd, or `0@0`. Two states that answer the same real sum have the same text, and a
    /// reader composes sums by adding these integers, so nothing rounds before the end. At most [`EXACT_TEXT_BYTES`].
    pub fn text(&self) -> String {
        if let Some(bits) = self.special() {
            let special = f64::from_bits(bits);
            return special_name(special).to_owned();
        }
        let (negative, size) = magnitude::magnitude(self.limbs);
        let Some((digits, low)) = digits::odd_part(&size) else { return "0@0".to_owned(); };
        let mut text = if negative { "-".to_owned() } else { String::new() };
        for (at, digit) in digits.iter().enumerate() {
            text.push_str(&format!("{digit:0width$x}", width = digit_step::digit_width(at)));
        }
        text.push_str(&format!("@{}", sum_step::exponent_of(low, UNIT)));
        text
    }
}

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
fn special_name(special: f64) -> &'static str {
    match sum_step::special_text(special.is_nan(), special > 0.0) {
        SpecialText::Nan => "nan",
        SpecialText::Infinite => "inf",
        SpecialText::NegativeInfinite => "-inf",
    }
}

/// A linear measure's exact value before its surface narrows it.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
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

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl LinearSum {
    /// Add a floating contributor with a signed multiplicity.
    pub fn add_float(&mut self, value: f64, weight: i64) {
        self.add_float_by(value, weight, f64::to_bits);
    }

    /// The measure's exact value: NULL with no net contributor, else the exact integer sum or, with a net floating
    /// contributor, the exact sum of every contributor rounded once. The integer rule is verified
    /// `sum_total::integer_total` (Lean `Aggregates.measured`, `sum_measured`).
    pub fn total(&self) -> Total {
        match self.chosen() {
            Chosen::Empty => Total::Empty,
            Chosen::Integer(sum) => Total::Integer(sum),
            Chosen::Exact(sum) => Total::Float(sum.value()),
        }
    }

    /// Whether a NaN or an infinity among the contributors decides the total. Where none does, an infinite
    /// [`Total::Float`] is a finite sum that no double holds.
    pub fn is_special(&self) -> bool { matches!(self.chosen(), Chosen::Exact(sum) if sum.special().is_some()) }

    /// The canonical text of the exact sum of every contributor, integers included ([`ExactSum::text`]): `None` when empty.
    /// Unlike [`Self::total`] it never leaves the representable range.
    pub fn exact_text(&self) -> Option<String> {
        match self.chosen() {
            Chosen::Empty => None,
            Chosen::Exact(sum) => Some(sum.text()),
            Chosen::Integer(sum) => {
                let mut exact = ExactSum::default();
                exact.add_integer(sum);
                Some(exact.text())
            }
        }
    }

    /// The exact average `sum / contributors`, rounded once to the nearest
    /// binary64 with ties to even: null when empty. Avoids double rounding when
    /// `|sum| > 2^53` and keeps finite means when `|sum| > f64::MAX`.
    pub fn average(&self) -> Option<f64> { self.mean_bits().map(f64::from_bits) }
}

#[cfg(verus_keep_ghost)]
verus! {
/// A signed integer occupying the low half of a 256-bit coefficient.
pub open spec fn extended(value: i128) -> Seq<u64> {
    let sign = if value < 0 { u64::MAX } else { 0u64 };
    seq![value as u64, ((value as u128) >> 64u128) as u64, sign, sign]
}

impl CoefficientSum {
    /// A narrower integer is present only when both pairs of discarded words are redundant.
    pub closed spec fn as_integer(self) -> Option<i128> {
        match self.coefficient() {
            None => None,
            Some(words) => {
                let sign = if words@[1] >= 0x8000_0000_0000_0000 { u64::MAX } else { 0u64 };
                if words@[2] == sign && words@[3] == sign {
                    Some((((words@[1] as u128) << 64u128) | words@[0] as u128) as i128)
                } else {
                    None
                }
            },
        }
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CoefficientSum {
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures forall|total: int| #[trigger] old(self).stands(total)
            ==> final(self).stands(total + coefficients::written(extended(value), 4)),
    ))]
    pub fn add_integer(&mut self, value: i128) {
        let words = sum_step::wide_integer(value);
        #[cfg(verus_keep_ghost)]
        proof! { assert(words@ =~= extended(value)); }
        self.add(words);
    }

    /// The total as an i128, or nothing where it needs more bits.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.as_integer()))]
    pub fn integer(&self) -> Option<i128> {
        sum_step::read_integer(self.narrowed()?)
    }
}

/// Exact fixed-width base-10 decimal accumulator for series buckets and rollups.
///
/// Every admitted 38-digit decimal (`scale ∈ 0..=38`, `|unscaled| < 10^38`) is
/// aligned once to fixed scale 38 (`unscaled * 10^(38 - scale) < 2^253`) and
/// accumulated in 384-bit two's-complement arithmetic (`[u64; 6]`). Sums compose
/// identically under any grouping or order, never allocate per sample, and check
/// the 38-digit decimal bound only when narrowing to a finished `Decimal`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DecimalSum {
    contributors: u64,
    total: CoefficientSum,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for DecimalSum {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.count() == 0, out.represents_zero(), out.number() == 0))]
    fn default() -> Self { DecimalSum::empty() }
}

#[cfg(verus_keep_ghost)]
vstd::prelude::verus! {
impl DecimalSum {
    pub closed spec fn count(self) -> int { self.contributors as int }
    pub closed spec fn represents_zero(self) -> bool { self.total.stands(0) }
    pub closed spec fn residue(self) -> int {
        rtdb_scalar::limbs::low(self.total.limbs@, 6)
    }
    pub closed spec fn number(self) -> int {
        coefficients::written(self.total.limbs@, 6)
    }
}

proof fn top_bit_is_sign(limbs: Seq<u64>)
    requires limbs.len() == 6,
    ensures
        rtdb_scalar::limbs::place(6) == 0x1_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000int,
        sum_step::below_zero(limbs[5]) <==> coefficients::written(limbs, 6) < 0,
{
    assert(rtdb_scalar::limbs::place(5) == 0x1_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000int) by (compute);
    assert(rtdb_scalar::limbs::place(6) == 0x1_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000int) by (compute);
    rtdb_scalar::limbs::low_is_below_its_place(limbs, 5);
    assert(rtdb_scalar::limbs::low(limbs, 6) == rtdb_scalar::limbs::low(limbs, 5) + limbs[5] * rtdb_scalar::limbs::place(5));
    assert((2 * rtdb_scalar::limbs::low(limbs, 6) >= rtdb_scalar::limbs::place(6)) <==> limbs[5] >= 0x8000_0000_0000_0000) by (nonlinear_arith)
        requires
            0 <= rtdb_scalar::limbs::low(limbs, 5) < rtdb_scalar::limbs::place(5),
            rtdb_scalar::limbs::low(limbs, 6) == rtdb_scalar::limbs::low(limbs, 5) + limbs[5] * rtdb_scalar::limbs::place(5),
            rtdb_scalar::limbs::place(5) == 0x1_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000int,
            rtdb_scalar::limbs::place(6) == 0x1_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000int;
}

proof fn written_same_low(limbs: Seq<u64>)
    requires limbs.len() == 6,
    ensures state::same(coefficients::written(limbs, 6), rtdb_scalar::limbs::low(limbs, 6), rtdb_scalar::limbs::place(6)),
{
    let w = rtdb_scalar::limbs::low(limbs, 6);
    let p = rtdb_scalar::limbs::place(6);
    if 2 * w < p {
        assert(state::wraps(coefficients::written(limbs, 6), w, p, 0));
    } else {
        assert(state::wraps(coefficients::written(limbs, 6), w, p, -1));
    }
}

proof fn exact_sum_when_fits(a: Seq<u64>, b: Seq<u64>, c: Seq<u64>)
    requires
        a.len() == 6, b.len() == 6, c.len() == 6,
        state::same(rtdb_scalar::limbs::low(c, 6), rtdb_scalar::limbs::low(a, 6) + rtdb_scalar::limbs::low(b, 6), rtdb_scalar::limbs::place(6)),
        sum_step::below_zero(a[5]) != sum_step::below_zero(b[5]) || sum_step::below_zero(c[5]) == sum_step::below_zero(a[5]),
    ensures
        coefficients::written(c, 6) == coefficients::written(a, 6) + coefficients::written(b, 6),
{
    top_bit_is_sign(a);
    top_bit_is_sign(b);
    top_bit_is_sign(c);
    rtdb_scalar::limbs::low_is_below_its_place(a, 6);
    rtdb_scalar::limbs::low_is_below_its_place(b, 6);
    rtdb_scalar::limbs::low_is_below_its_place(c, 6);
    let p = rtdb_scalar::limbs::place(6);
    let av = coefficients::written(a, 6);
    let bv = coefficients::written(b, 6);
    let cv = coefficients::written(c, 6);
    written_same_low(a);
    written_same_low(b);
    written_same_low(c);
    state::same_through(cv, rtdb_scalar::limbs::low(c, 6), rtdb_scalar::limbs::low(a, 6) + rtdb_scalar::limbs::low(b, 6), p);
    let ka = choose|t: int| #[trigger] state::wraps(av, rtdb_scalar::limbs::low(a, 6), p, t);
    let kb = choose|t: int| #[trigger] state::wraps(bv, rtdb_scalar::limbs::low(b, 6), p, t);
    assert((-ka - kb) * p == -(ka * p) - (kb * p)) by (nonlinear_arith);
    assert(state::wraps(rtdb_scalar::limbs::low(a, 6) + rtdb_scalar::limbs::low(b, 6), av + bv, p, -ka - kb));
    state::same_through(cv, rtdb_scalar::limbs::low(a, 6) + rtdb_scalar::limbs::low(b, 6), av + bv, p);
    state::same_is_equal(cv, av + bv, p);
}

/// Only limbs that are all zero write zero.
proof fn only_zeros_write_zero(limbs: Seq<u64>, n: nat)
    requires n <= limbs.len(), rtdb_scalar::limbs::low(limbs, n) == 0,
    ensures forall|i: int| 0 <= i < n ==> #[trigger] limbs[i] == 0,
    decreases n,
{
    if n > 0 {
        let before = (n - 1) as nat;
        let (rest, limb, unit) = (rtdb_scalar::limbs::low(limbs, before), limbs[n - 1] as int, rtdb_scalar::limbs::place(before));
        rtdb_scalar::limbs::low_is_below_its_place(limbs, before);
        assert(rest + limb * unit == 0);
        assert(limb * unit >= 0) by (nonlinear_arith) requires limb >= 0, unit > 0;
        assert(limb == 0) by (nonlinear_arith) requires limb * unit == 0, unit > 0;
        only_zeros_write_zero(limbs, before);
    }
}

/// The size of a multiple of `10^(first + last)`, as a multiple of both powers.
proof fn size_of_a_multiple(number: int, size: int, first: nat, last: nat) -> (times: int)
    requires
        size == if number < 0 { -number } else { number },
        number % rtdb_scalar::tens::tens(first + last) == 0,
    ensures size == (times * rtdb_scalar::tens::tens(last)) * rtdb_scalar::tens::tens(first),
{
    let (a, b, both) = (rtdb_scalar::tens::tens(first), rtdb_scalar::tens::tens(last), rtdb_scalar::tens::tens(first + last));
    rtdb_scalar::tens::tens_add(first, last);
    rtdb_scalar::tens::tens_rise(first + last, first + last);
    vstd::arithmetic::div_mod::lemma_fundamental_div_mod(number, both);
    let turns = number / both;
    assert(number == both * turns);
    if number < 0 {
        assert(size == ((-turns) * b) * a) by (nonlinear_arith) requires size == -number, number == both * turns, both == a * b;
        -turns
    } else {
        assert(size == (turns * b) * a) by (nonlinear_arith) requires size == number, number == both * turns, both == a * b;
        turns
    }
}

/// Where a number is a multiple of `10^(first + last)`, the first division of its size leaves no rest.
proof fn first_places_go(number: int, size: int, first: nat, last: nat)
    requires
        size == if number < 0 { -number } else { number },
        number % rtdb_scalar::tens::tens(first + last) == 0,
    ensures size % rtdb_scalar::tens::tens(first) == 0,
{
    let times = size_of_a_multiple(number, size, first, last);
    rtdb_scalar::tens::tens_rise(first, first);
    vstd::arithmetic::div_mod::lemma_fundamental_div_mod_converse(
        size, rtdb_scalar::tens::tens(first), times * rtdb_scalar::tens::tens(last), 0);
}

/// And the second division leaves none either.
proof fn last_places_go(number: int, size: int, once: int, first: nat, last: nat)
    requires
        size == if number < 0 { -number } else { number },
        number % rtdb_scalar::tens::tens(first + last) == 0,
        size == once * rtdb_scalar::tens::tens(first),
    ensures once % rtdb_scalar::tens::tens(last) == 0,
{
    let times = size_of_a_multiple(number, size, first, last);
    let (a, b) = (rtdb_scalar::tens::tens(first), rtdb_scalar::tens::tens(last));
    let quotient = times * b;
    rtdb_scalar::tens::tens_rise(first, first);
    rtdb_scalar::tens::tens_rise(last, last);
    assert((once - quotient) * a == 0) by (nonlinear_arith) requires once * a == quotient * a;
    assert(once == quotient) by (nonlinear_arith) requires (once - quotient) * a == 0, a >= 1;
    vstd::arithmetic::div_mod::lemma_fundamental_div_mod_converse(once, b, times, 0);
}

/// Two divisions without a rest are one by `10^(first + last)`, and the quotient is no larger than the size.
proof fn both_places_went(number: int, size: int, once: int, twice: int, first: nat, last: nat)
    requires
        size == if number < 0 { -number } else { number }, number != 0, twice >= 0,
        size == once * rtdb_scalar::tens::tens(first), once == twice * rtdb_scalar::tens::tens(last),
    ensures
        number % rtdb_scalar::tens::tens(first + last) == 0,
        number == (if number < 0 { -twice } else { twice }) * rtdb_scalar::tens::tens(first + last),
        0 < twice <= size,
{
    let (a, b, both) = (rtdb_scalar::tens::tens(first), rtdb_scalar::tens::tens(last), rtdb_scalar::tens::tens(first + last));
    rtdb_scalar::tens::tens_add(first, last);
    rtdb_scalar::tens::tens_rise(first + last, first + last);
    assert(size == twice * both) by (nonlinear_arith) requires size == once * a, once == twice * b, both == a * b;
    assert(0 < twice <= size) by (nonlinear_arith) requires size == twice * both, size > 0, twice >= 0, both >= 1;
    let signed = if number < 0 { -twice } else { twice };
    assert((-twice) * both == -(twice * both)) by (nonlinear_arith);
    vstd::arithmetic::div_mod::lemma_fundamental_div_mod_converse(number, both, signed, 0);
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl DecimalSum {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.contributors == 0, out.total.stands(0), out.number() == 0,
    ))]
    fn empty() -> Self {
        let out = Self { contributors: 0, total: CoefficientSum::zero() };
        #[cfg(verus_keep_ghost)]
        proof! { coefficients::signed_value_is_written(out.total); }
        out
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires gap <= 38,
    ensures out == rtdb_scalar::tens::tens(gap as nat),
))]
fn ten_power(gap: u32) -> u128 {
    let mut out = 1u128;
    let mut i = 0u32;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant i <= gap <= 38, out == rtdb_scalar::tens::tens(i as nat),
        decreases gap - i,
    ))]
    while i < gap {
        #[cfg(verus_keep_ghost)]
        proof! {
            rtdb_scalar::tens::tens_rise(i as nat + 1, 38);
            assert(rtdb_scalar::tens::tens(38) == 100_000_000_000_000_000_000_000_000_000_000_000_000int) by (compute_only);
            assert(rtdb_scalar::tens::tens(i as nat + 1) == 10 * out);
        }
        out *= 10;
        i += 1;
    }
    out
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if value < 0 { -value } else { value as int },
))]
fn abs_i128(value: i128) -> u128 {
    if value == i128::MIN {
        0x8000_0000_0000_0000_0000_0000_0000_0000u128
    } else if value < 0 {
        (-value) as u128
    } else {
        value as u128
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if value < 0 { -value } else { value as int },
))]
fn abs_i64(value: i64) -> u64 {
    if value == i64::MIN {
        0x8000_0000_0000_0000u64
    } else if value < 0 {
        (-value) as u64
    } else {
        value as u64
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl DecimalSum {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires scale <= DEC_SCALE,
        ensures
            decimal_words::whole(out.1@) == (if unscaled < 0 { -unscaled } else { unscaled as int })
                * rtdb_scalar::tens::tens((DEC_SCALE - scale) as nat),
            unscaled == 0 ==> !out.0 && decimal_words::whole(out.1@) == 0,
            unscaled != 0 ==> out.0 == (unscaled < 0),
    ))]
    fn aligned(unscaled: i128, scale: u8) -> (bool, [u64; DEC_LIMBS]) {
        let Some(negative) = digit_step::addend_sign(unscaled) else {
            let zeros = [0; DEC_LIMBS];
            #[cfg(verus_keep_ghost)]
            proof! {
                state::empty_limbs(zeros@, 0, 6);
                assert(0 * rtdb_scalar::tens::tens((DEC_SCALE - scale) as nat) == 0);
            }
            return (false, zeros);
        };
        let factor = ten_power(sum_step::scale_gap(scale));
        let prod = product::product(abs_i128(unscaled), factor);
        let size = digit_step::widened(prod);
        #[cfg(verus_keep_ghost)]
        proof! {
            rtdb_scalar::limbs::low_reads_its_limbs(size@, prod@, 4);
            assert(rtdb_scalar::limbs::low(size@, 5) == rtdb_scalar::limbs::low(size@, 4) + size@[4] * rtdb_scalar::limbs::place(4));
            assert(rtdb_scalar::limbs::low(size@, 6) == rtdb_scalar::limbs::low(size@, 5) + size@[5] * rtdb_scalar::limbs::place(5));
        }
        (negative, size)
    }

    /// Apply a signed multiplicity without mutating the old sum on refusal.
    /// A 128-bit magnitude times 10^38 times a 64-bit weight occupies at most 319 bits.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out matches Some(next) ==> {
                &&& scale <= 38
                &&& next.count() == self.count() + delta
                &&& (next.count() == 0 ==> next.number() == 0)
                &&& (next.count() > 0 ==> next.number() == self.number()
                    + (unscaled * delta) * rtdb_scalar::tens::tens((38 - scale) as nat))
            },
    ))]
    pub fn changed(mut self, unscaled: i128, scale: u8, delta: i64) -> Option<Self> {
        self.contributors = sum_step::changed_count(self.contributors, scale, delta)?;
        if self.is_empty() { return Some(Self::default()); }
        let (subtract, size) = Self::aligned(unscaled, scale);
        let product = decimal_words::scaled(size, abs_i64(delta))?;
        let neg = sum_step::weighted_negative(subtract, delta);
        let term = if neg { negated(product) } else { product };
        let top = DEC_LIMBS - 1;
        let before = self.total.limbs[top];
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost old_limbs = self.total.limbs@; }
        state::add_limbs(&mut self.total.limbs, &term);
        if sum_step::sum_fits(before, term[top], self.total.limbs[top]) {
            #[cfg(verus_keep_ghost)]
            proof! {
                let p = rtdb_scalar::limbs::place(6);
                top_bit_is_sign(old_limbs);
                rtdb_scalar::tens::tens_rise((DEC_SCALE - scale) as nat, 38);
                assert(rtdb_scalar::tens::tens(38) == 100_000_000_000_000_000_000_000_000_000_000_000_000int) by (compute_only);
                let mag = decimal_words::whole(product@);
                let t = rtdb_scalar::tens::tens((DEC_SCALE - scale) as nat);
                let u_abs: int = if unscaled < 0 { -unscaled } else { unscaled as int };
                let d_abs: int = if delta < 0 { -delta } else { delta as int };
                assert(mag == (u_abs * t) * d_abs);
                if unscaled == 0 {
                    assert(0 * t == 0 && 0 * d_abs == 0) by (nonlinear_arith);
                }
                assert(2 * mag < p) by (nonlinear_arith)
                    requires
                        mag == (u_abs * t) * d_abs,
                        0 <= u_abs <= 0x8000_0000_0000_0000_0000_0000_0000_0000int,
                        1 <= t <= 100_000_000_000_000_000_000_000_000_000_000_000_000int,
                        0 <= d_abs <= 0x8000_0000_0000_0000int,
                        p == 0x1_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000int;
                assert(coefficients::written(term@, 6) == (unscaled * delta) * t) by (nonlinear_arith)
                    requires
                        mag == (u_abs * t) * d_abs,
                        0 <= mag,
                        2 * mag < p,
                        u_abs == if unscaled < 0 { -unscaled } else { unscaled as int },
                        d_abs == if delta < 0 { -delta } else { delta as int },
                        unscaled == 0 ==> !subtract && mag == 0,
                        unscaled != 0 ==> subtract == (unscaled < 0),
                        neg == (subtract && delta >= 0 || !subtract && delta < 0),
                        neg && mag > 0 ==> rtdb_scalar::limbs::low(term@, 6) == p - mag,
                        neg && mag == 0 ==> rtdb_scalar::limbs::low(term@, 6) == 0,
                        !neg ==> rtdb_scalar::limbs::low(term@, 6) == mag,
                        coefficients::written(term@, 6) == if 2 * rtdb_scalar::limbs::low(term@, 6) < p {
                            rtdb_scalar::limbs::low(term@, 6)
                        } else {
                            rtdb_scalar::limbs::low(term@, 6) - p
                        };
                exact_sum_when_fits(old_limbs, term@, self.total.limbs@);
            }
            Some(self)
        } else {
            None
        }
    }

    /// Lower the fixed-scale coefficient exactly, before narrowing to any output width.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Some <==> scale <= 38 && self.number() % rtdb_scalar::tens::tens((38 - scale) as nat) == 0,
            out matches Some(lowered) ==>
                self.number() == coefficients::written(lowered.limbs@, 6) * rtdb_scalar::tens::tens((38 - scale) as nat),
    ))]
    fn at_scale(&self, scale: u8) -> Option<CoefficientSum> {
        let (first, last) = decimal_words::scale_parts(scale)?;
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost number = self.number();
            let ghost places = (38 - scale) as nat;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(first as nat + last as nat == places);
            rtdb_scalar::tens::tens_rise(places, places);
        }
        let Some((negative, size)) = signed_size(self.total.limbs) else {
            let zero = CoefficientSum::zero();
            #[cfg(verus_keep_ghost)]
            proof! {
                coefficients::signed_value_is_written(zero);
                assert(0 * rtdb_scalar::tens::tens(places) == 0);
                vstd::arithmetic::div_mod::lemma_fundamental_div_mod_converse(0, rtdb_scalar::tens::tens(places), 0, 0);
            }
            return Some(zero);
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            if number % rtdb_scalar::tens::tens(places) == 0 {
                first_places_go(number, decimal_words::whole(size@), first as nat, last as nat);
            }
        }
        let once = decimal_words::remove_places(size, first)?;
        #[cfg(verus_keep_ghost)]
        proof! {
            if number % rtdb_scalar::tens::tens(places) == 0 {
                last_places_go(number, decimal_words::whole(size@), decimal_words::whole(once@), first as nat, last as nat);
            }
        }
        let quotient = decimal_words::remove_places(once, last)?;
        #[cfg(verus_keep_ghost)]
        proof! {
            rtdb_scalar::limbs::low_is_below_its_place(self.total.limbs@, 6);
            rtdb_scalar::limbs::low_is_below_its_place(quotient@, 6);
            both_places_went(
                number, decimal_words::whole(size@), decimal_words::whole(once@), decimal_words::whole(quotient@),
                first as nat, last as nat,
            );
        }
        Some(CoefficientSum { limbs: if negative { negated(quotient) } else { quotient } })
    }

    /// Whether the sum has no digit below `scale`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (scale <= 38 && self.number() % rtdb_scalar::tens::tens((38 - scale) as nat) == 0),
    ))]
    pub fn fits_scale(&self, scale: u8) -> bool { self.at_scale(scale).is_some() }
}

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl DecimalSum {
    /// Add one 38-digit decimal (`scale <= 38`).
    pub fn add_decimal(&mut self, unscaled: i128, scale: u8) {
        debug_assert!(scale <= DEC_SCALE);
        self.contributors = sum_step::contributors_of(self.contributors, 1);
        let (negative, size) = Self::aligned(unscaled, scale);
        let term = if negative { negated(size) } else { size };
        state::add_limbs(&mut self.total.limbs, &term);
    }

    pub fn unscaled_at(&self, scale: u8) -> Option<i128> { self.at_scale(scale)?.integer() }

    /// Round the exact mean once, even when the sum exceeds the decimal output width.
    #[cfg(any(not(verus_keep_ghost), feature = "verus"))]
    pub fn average(&self) -> Option<f64> {
        if self.is_empty() { return None; }
        let Some((negative, size)) = signed_size(self.total.limbs) else { return Some(0.0); };
        let denominator = BigUint::from(self.contributors) * BigUint::from(10_u128.pow(u32::from(DEC_SCALE)));
        let near = ratio::rounded_ratio(&ratio::of_limbs(&size), &denominator, UNIT);
        Some(f64::from_bits(answer::with_sign(negative, near)))
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl DecimalSum {
    /// Merge another decimal sum.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures
            final(self).count() == if old(self).count() + other.count() > u64::MAX {
                u64::MAX as int
            } else { old(self).count() + other.count() },
            state::same(final(self).residue(), old(self).residue() + other.residue(), rtdb_scalar::limbs::place(6)),
    ))]
    pub fn merge(&mut self, other: &Self) {
        self.contributors = sum_step::contributors_of(self.contributors, other.contributors);
        state::add_limbs(&mut self.total.limbs, &other.total.limbs);
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.count()))]
    pub fn contributors(&self) -> u64 { self.contributors }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.count() == 0)))]
    pub fn is_empty(&self) -> bool { sum_step::no_contributors(self.contributors) }
}

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl DecimalSum {
    /// Canonical exact base-10 text prefixed with `"d:"` (`"d:0"`, `"d:1.5"`,
    /// `"d:-0.005"`), `None` when empty. Unbounded by 38 digits so panes compose
    /// before narrowing; at most 120 bytes (`<= EXACT_TEXT_BYTES`).
    pub fn exact_text(&self) -> Option<String> {
        if self.is_empty() { return None; }
        let Some((negative, size)) = signed_size(self.total.limbs) else { return Some("d:0".to_owned()); };
        let digits = ratio::of_limbs(&size).to_str_radix(10);
        let scale = usize::from(DEC_SCALE);
        let (whole, frac) = match sum_step::whole_digits(digits.len(), scale).and_then(|split| digits.split_at_checked(split)) {
            Some((whole, frac)) => (whole, Cow::Borrowed(frac)),
            None => ("0", Cow::Owned(format!("{digits:0>scale$}"))),
        };
        let frac = frac.trim_end_matches('0');
        let sign = if negative { "-" } else { "" };
        if digit_step::shows_point(frac.len()) {
            Some(format!("d:{sign}{whole}.{frac}"))
        } else {
            Some(format!("d:{sign}{whole}"))
        }
    }

    /// Narrow the exact sum to a canonical 38-digit decimal `(unscaled, scale)`
    /// with trailing fractional zeros removed. Returns `None` when empty or
    /// outside 38 digits.
    pub fn to_decimal_128(&self) -> Option<(i128, u8)> {
        if self.is_empty() { return None; }
        let Some((negative, size)) = signed_size(self.total.limbs) else { return Some((0, 0)); };
        let digits = ratio::of_limbs(&size).to_str_radix(10);
        let trailing = digit_step::zeros_after(digits.len(), digits.trim_end_matches('0').len());
        let (kept, scale) = sum_step::narrowed_digits(digits.len(), trailing)?;
        let size = digits.get(..kept)?.parse::<u128>().ok()?;
        Some((sum_step::signed_number(negative, size)?, scale))
    }
}

/// Whether a total of two's complement is below zero, and its size. None where it is zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> coefficients::written(limbs@, 6) == 0,
        out matches Some(signed) ==> {
            &&& signed.0 == (coefficients::written(limbs@, 6) < 0)
            &&& decimal_words::whole(signed.1@) == if signed.0 {
                -coefficients::written(limbs@, 6)
            } else {
                coefficients::written(limbs@, 6)
            }
        },
))]
fn signed_size(limbs: [u64; DEC_LIMBS]) -> Option<(bool, [u64; DEC_LIMBS])> {
    let negative = sum_step::is_negative(limbs[DEC_LIMBS - 1]);
    let size = if negative { negated(limbs) } else { limbs };
    #[cfg(verus_keep_ghost)]
    proof! {
        top_bit_is_sign(limbs@);
        rtdb_scalar::limbs::low_is_below_its_place(limbs@, 6);
        if sum_step::all_zero(size@) { state::empty_limbs(size@, 0, 6); }
        if decimal_words::whole(size@) == 0 { only_zeros_write_zero(size@, 6); }
    }
    digit_step::signed_or_zero(negative, sum_step::is_zero(&size), size)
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
    fn both_upper_limbs_must_extend_the_integer_sign() {
        use super::{DecimalSum, sum_step};

        for value in [i128::MIN, -1, 0, 1, i128::MAX] {
            let extended = sum_step::wide_integer(value);
            assert_eq!(sum_step::read_integer(extended), Some(value));
            for limb in [2, 3] {
                let mut damaged = extended;
                damaged[limb] ^= 1;
                assert_eq!(sum_step::read_integer(damaged), None);
            }
        }
        let mut decimals = DecimalSum::default();
        assert!(decimals.is_empty());
        decimals.add_decimal(0, 0);
        assert!(!decimals.is_empty());
        assert_eq!(decimals.to_decimal_128(), Some((0, 0)));
    }

    #[test]
    fn a_total_of_coefficients_is_judged_once_whatever_the_order() {
        use super::CoefficientSum;
        let (most, least) = (i128::MAX, i128::MIN);
        for (rows, total) in [
            ([most, most, -most], Some(most)), ([most, -most, most], Some(most)), ([-most, most, most], Some(most)),
            ([most, 1, 0], None), ([0, 1, most], None), ([least, -1, 1], Some(least)), ([least, 1, -1], Some(least)),
            ([least, -1, 0], None), ([least, least, most], None), ([-1, 0, 1], Some(0)), ([-5, 2, 0], Some(-3)),
        ] {
            let mut sum = CoefficientSum::zero();
            for row in rows { sum.add_integer(row); }
            assert_eq!(sum.integer(), total, "{rows:?}");
            assert!(sum.narrowed().is_some(), "{rows:?}");
        }
        // The same at the ends of 256 bits.
        let (most, least, one) = ([u64::MAX, u64::MAX, u64::MAX, u64::MAX >> 1], [0, 0, 0, 1 << 63], [1, 0, 0, 0]);
        let minus = [u64::MAX; 4];
        for (rows, total) in [
            ([most, one, minus], Some(most)), ([minus, most, one], Some(most)), ([most, one, one], None),
            ([least, minus, one], Some(least)), ([least, minus, minus], None), ([most, least, one], Some([0; 4])),
        ] {
            let mut sum = CoefficientSum::zero();
            for row in rows { sum.add(row); }
            assert_eq!(sum.narrowed(), total, "{rows:?}");
        }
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
    fn decimal_weights_match_series_and_retract_without_narrowing() {
        use super::DecimalSum;
        let mut series = DecimalSum::default();
        for _ in 0..3 { series.add_decimal(-125, 2); }
        let held = DecimalSum::default().changed(-125, 2, 3).unwrap();
        assert_eq!(series, held);
        assert_eq!(held.average(), Some(-1.25));
        assert_eq!(held.unscaled_at(3), Some(-3750));
        assert!(!held.fits_scale(1));
        let large = held.changed(i128::MAX, 0, i64::MAX - 3).unwrap();
        assert_eq!(large.unscaled_at(0), None);
        assert_eq!(large.changed(i128::MAX, 0, 3 - i64::MAX), Some(held));
        assert!(held.changed(-125, 2, -4).is_none());
        assert_eq!(held.changed(-125, 2, -3), Some(DecimalSum::default()));
    }

    #[test]
    fn decimal_sum_aligns_scales_cancels_across_panes_and_checks_38_digit_bounds() {
        use super::{DecimalSum, EXACT_TEXT_BYTES};
        let mut sum = DecimalSum::default();
        assert_eq!(sum.exact_text(), None);
        assert_eq!(sum.to_decimal_128(), None);

        sum.add_decimal(15, 1);    // 1.5
        sum.add_decimal(150, 2);   // 1.50
        sum.add_decimal(5, 3);     // 0.005
        sum.add_decimal(-5, 3);    // -0.005
        assert_eq!(sum.exact_text().as_deref(), Some("d:3"));
        assert_eq!(sum.to_decimal_128(), Some((3, 0)));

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
