//! What an exact sum answers: which of its parts, and the binary64 bits of the total and of the mean.
//!
//! Each answer is rounded once, from the exact value, with ties to even (`nearest::rounds`). The Verus area is
//! `exact_sum`. Its premises: every total fits its word ([`Tally::fits`], [`spans`]), and where no double remains the
//! retracted ones cancelled ([`cancels`]). The law `present_rows_cancel` gives the second for the rows of a table.

#![allow(unexpected_cfgs)]

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::{arithmetic::power2::{lemma2_to64, lemma2_to64_rest, lemma_pow2_pos, pow2}, prelude::*};

use super::magnitude::{highest, magnitude, rounded};
use super::nearest::INFINITE;
use super::ratio::{of_limbs, rounded_ratio};
use super::state::{ExactSum, LinearSum};
use super::wide::of;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use super::{
    nearest::rounds,
    state::{a_state_holds_its_totals, a_sum_holds_its_totals, place_is_a_power, signed, Tally, LIMBS, UNIT},
};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use crate::limbs::{low_is_below_its_place, place};
use crate::sum_total::integer_total;

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
const SIGN: u64 = 0x8000_0000_0000_0000;
const QUIET_NAN: u64 = 0x7ff8_0000_0000_0000;

/// The part of a linear sum that answers. It lives for one answer, so its size does not matter.
#[allow(clippy::large_enum_variant)]
pub(super) enum Chosen {
    Empty,
    Integer(i128),
    /// The sum of every contributor, integers included.
    Exact(ExactSum),
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

/// The sum of every contributor in units.
pub open spec fn total(tally: Tally) -> int { tally.sum + tally.integer * pow2(UNIT as nat) }

/// The sum lies in the range of the limbs.
pub open spec fn spans(sum: int) -> bool { -place(LIMBS as nat) <= 2 * sum < place(LIMBS as nat) }

pub open spec fn cancels(tally: Tally) -> bool {
    tally.floats == 0 ==> tally.sum == 0 && tally.nan == 0 && tally.up == 0 && tally.down == 0
}

pub open spec fn legal(tally: Tally) -> bool { tally.fits() && cancels(tally) && spans(tally.sum) && spans(total(tally)) }

/// `out` is `sum / count` rounded once. A NaN, or infinities of both signs, make it a NaN, and one infinity makes it that
/// infinity.
pub open spec fn answered(tally: Tally, sum: int, count: int, out: u64) -> bool {
    if tally.nan > 0 || tally.up > 0 && tally.down > 0 { out == 0x7ff8_0000_0000_0000 }
    else if tally.up > 0 { out == INFINITE }
    else if tally.down > 0 { out == INFINITE + 0x8000_0000_0000_0000 }
    else if sum == 0 { out == 0 }
    else if sum > 0 { out <= INFINITE && rounds(sum, count, out) }
    else { out >= 0x8000_0000_0000_0000 && rounds(-sum, count, (out - 0x8000_0000_0000_0000) as u64) }
}

}

/// The bits with the sign.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires bits <= INFINITE,
    ensures out == if negative { bits + 0x8000_0000_0000_0000 } else { bits as int },
))]
pub(super) fn with_sign(negative: bool, bits: u64) -> u64 { if negative { bits + SIGN } else { bits } }

impl ExactSum {
    /// The answer that a NaN or an infinity decides.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures forall|tally: Tally| #[trigger] self.stands(tally) && tally.fits() ==> match out {
            Some(bits) => tally.nan > 0 || tally.up > 0 || tally.down > 0,
            None => tally.nan <= 0 && tally.up <= 0 && tally.down <= 0,
        } && (out matches Some(bits) ==> forall|sum: int, count: int| #[trigger] answered(tally, sum, count, bits)),
    ))]
    pub(super) fn special(&self) -> Option<u64> {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert forall|tally: Tally| #[trigger] self.stands(tally) && tally.fits() implies
                self.nan == tally.nan && self.positive_infinity == tally.up && self.negative_infinity == tally.down by {
                a_sum_holds_its_totals(*self, tally);
            }
        }
        if self.nan > 0 || (self.positive_infinity > 0 && self.negative_infinity > 0) { Some(QUIET_NAN) }
        else if self.positive_infinity > 0 { Some(INFINITE) }
        else if self.negative_infinity > 0 { Some(INFINITE + SIGN) }
        else { None }
    }

    /// The bits of the canonical double for the current multiset.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures forall|tally: Tally| #[trigger] self.stands(tally) && tally.fits() && spans(tally.sum)
            ==> answered(tally, tally.sum, 1, out),
    ))]
    pub(super) fn bits(&self) -> u64 {
        if let Some(bits) = self.special() { return bits; }
        let (negative, size) = magnitude(self.limbs);
        let near = rounded(&size);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert forall|tally: Tally| #[trigger] self.stands(tally) && tally.fits() && spans(tally.sum)
                implies signed(self.limbs@) == tally.sum by { super::state::the_limbs_hold_the_sum(*self, tally); }
        }
        with_sign(negative, near)
    }

    /// The bits of the sum divided by a positive count.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        requires count > 0,
        ensures forall|tally: Tally| #[trigger] self.stands(tally) && tally.fits() && spans(tally.sum)
            ==> answered(tally, tally.sum, count as int, out),
    ))]
    pub(super) fn quotient(&self, count: u128) -> u64 {
        if let Some(bits) = self.special() { return bits; }
        let (negative, size) = magnitude(self.limbs);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            lemma2_to64(); lemma2_to64_rest();
            vstd::arithmetic::power2::lemma_pow2_adds(64, 64);
            vstd::arithmetic::power2::lemma_pow2_strictly_increases(128, 2240);
            low_is_below_its_place(size@, LIMBS as nat);
            place_is_a_power(LIMBS as nat);
            assert forall|tally: Tally| #[trigger] self.stands(tally) && tally.fits() && spans(tally.sum)
                implies signed(self.limbs@) == tally.sum by { super::state::the_limbs_hold_the_sum(*self, tally); }
        }
        let near = match highest(&size) {
            None => 0,
            Some(high) => {
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    lemma_pow2_pos(high as nat);
                    let whole = super::magnitude::value(size);
                    assert(whole * pow2(0) == whole) by (nonlinear_arith) requires pow2(0) == 1;
                }
                rounded_ratio(&of_limbs(&size), &of(count), 0)
            }
        };
        with_sign(negative, near)
    }
}

impl LinearSum {
    /// The part that answers: nothing without a net contributor, the exact integer where no double remains, and the exact
    /// sum of both kinds otherwise.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures forall|tally: Tally| #[trigger] self.stands(tally) && legal(tally) ==> match out {
            Chosen::Empty => tally.contributors == 0,
            Chosen::Integer(sum) => tally.contributors != 0 && tally.floats == 0 && sum == tally.integer,
            Chosen::Exact(sum) => tally.contributors != 0 && tally.floats != 0
                && sum.stands(Tally { sum: total(tally), ..tally }),
        },
    ))]
    pub(super) fn chosen(&self) -> Chosen {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert forall|tally: Tally| #[trigger] self.stands(tally) && legal(tally) implies
                self.contributors == tally.contributors && self.floats == tally.floats && self.integer == tally.integer
                    && (self.fraction matches Some(fraction) ==> fraction.stands(tally))
                    && (self.fraction is None ==> tally.floats == 0) by {
                a_state_holds_its_totals(*self, tally);
            }
        }
        let integer = match integer_total(self.contributors, self.integer) {
            Some(integer) => integer,
            None => return Chosen::Empty,
        };
        match &self.fraction {
            Some(fraction) => {
                // Where no double remains, the retracted ones cancelled exactly.
                if self.floats == 0 { return Chosen::Integer(integer); }
                let mut sum = fraction.copied();
                sum.add_integer(integer);
                Chosen::Exact(sum)
            }
            None => Chosen::Integer(integer),
        }
    }

    /// The bits of the exact mean. `None` without a net contributor.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures forall|tally: Tally| #[trigger] self.stands(tally) && legal(tally) ==> match out {
            None => tally.contributors <= 0,
            Some(bits) => answered(tally, total(tally), tally.contributors, bits),
        },
    ))]
    pub(super) fn mean_bits(&self) -> Option<u64> {
        if self.contributors <= 0 {
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                assert forall|tally: Tally| #[trigger] self.stands(tally) && legal(tally) implies tally.contributors <= 0 by {
                    a_state_holds_its_totals(*self, tally);
                }
            }
            return None;
        }
        let count = self.contributors as u128;
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert forall|tally: Tally| #[trigger] self.stands(tally) && legal(tally) implies tally.contributors == count by {
                a_state_holds_its_totals(*self, tally);
            }
        }
        match self.chosen() {
            Chosen::Empty => None,
            Chosen::Exact(sum) => {
                let bits = sum.quotient(count);
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    assert forall|tally: Tally| #[trigger] self.stands(tally) && legal(tally)
                        implies answered(tally, total(tally), tally.contributors, bits) by {
                        let whole = Tally { sum: total(tally), ..tally };
                        assert(sum.stands(whole) && whole.fits());
                        assert(answered(whole, whole.sum, count as int, bits));
                    }
                }
                Some(bits)
            }
            Chosen::Integer(sum) => {
                if sum == 0 { return Some(0); }
                let size = if sum < 0 { -(sum + 1) as u128 + 1 } else { sum as u128 };
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    lemma2_to64(); lemma2_to64_rest();
                    vstd::arithmetic::power2::lemma_pow2_adds(64, 64);
                    vstd::arithmetic::power2::lemma_pow2_strictly_increases(128, 2240);
                    lemma_pow2_pos(1074);
                }
                let near = rounded_ratio(&of(size), &of(count), 1074);
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    assert forall|tally: Tally| #[trigger] self.stands(tally) && legal(tally)
                        implies answered(tally, total(tally), tally.contributors, if sum < 0 { (near + 0x8000_0000_0000_0000) as u64 } else { near }) by {
                        let unit = pow2(1074) as int;
                        a_state_holds_its_totals(*self, tally);
                        assert(tally.sum == 0 && total(tally) == sum * unit);
                        assert(sum < 0 ==> sum * unit < 0 && -(sum * unit) == size * unit) by (nonlinear_arith)
                            requires unit > 0, sum < 0 ==> size == -sum;
                        assert(sum > 0 ==> sum * unit > 0) by (nonlinear_arith) requires unit > 0;
                    }
                }
                Some(with_sign(sum < 0, near))
            }
        }
    }
}
