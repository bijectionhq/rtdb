//! How the whole part of a decimal, and the integer nearest to it, are computed from its coefficient and scale.
//!
//! A decimal is its coefficient over a power of ten, and its whole part truncates toward zero (`whole_of`). `whole_part`
//! says by which power the coefficient is divided or multiplied, and where no arithmetic is needed. It holds for each
//! coefficient of at most 256 bits. `nearest_whole` takes a coefficient of 128 bits to the nearest integer, a half away
//! from zero (`is_nearest`). `verification/verus/whole_part` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use crate::tens::{tens, tens_rise};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
#[cfg(verus_keep_ghost)]
use vstd::arithmetic::div_mod::{lemma_fundamental_div_mod, lemma_mod_pos_bound};

/// What gives the whole part of a coefficient that is not zero.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum WholePart {
    /// It is zero.
    Zero,
    /// The coefficient over this power of ten, truncated toward zero.
    Over(u32),
    /// The coefficient times this power of ten.
    Times(u32),
    /// It lies outside the signed 128-bit integers.
    Outside,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn truncated(dividend: int, divisor: int) -> int {
    if dividend < 0 { -((-dividend) / divisor) } else { dividend / divisor }
}

/// The whole part of `coefficient / 10^scale`.
pub open spec fn whole_of(coefficient: int, scale: int) -> int {
    if scale >= 0 { truncated(coefficient, tens(scale as nat)) } else { coefficient * tens((-scale) as nat) }
}

/// The size of the least signed integer of 256 bits.
pub open spec fn widest() -> int { 57896044618658097711785492504343953926634992332820282019728792003956564819968int }

pub open spec fn gives(out: WholePart, coefficient: int, scale: int) -> bool {
    match out {
        WholePart::Zero => whole_of(coefficient, scale) == 0,
        WholePart::Over(power) => whole_of(coefficient, scale) == truncated(coefficient, tens(power as nat)),
        WholePart::Times(power) => whole_of(coefficient, scale) == coefficient * tens(power as nat),
        WholePart::Outside => whole_of(coefficient, scale) < i128::MIN || whole_of(coefficient, scale) > i128::MAX,
    }
}

pub open spec fn size(x: int) -> int { if x < 0 { -x } else { x } }

/// `whole` is the integer nearest to `sized / power`, the upper one at a half. One integer satisfies it.
pub open spec fn rounds(sized: int, power: int, whole: int) -> bool {
    power * (2 * whole - 1) <= 2 * sized && 2 * sized < power * (2 * whole + 1)
}

/// `whole` is the integer nearest to `coefficient / 10^scale`, the one further from zero at a half.
pub open spec fn is_nearest(coefficient: int, scale: int, whole: int) -> bool {
    if scale <= 0 {
        whole == coefficient * tens((-scale) as nat)
    } else {
        &&& rounds(size(coefficient), tens(scale as nat), size(whole))
        &&& whole < 0 ==> coefficient < 0
        &&& whole > 0 ==> coefficient > 0
    }
}

/// A coefficient of 256 bits is smaller than the power of ten of any scale past 77.
proof fn a_fraction_alone(coefficient: int, scale: int)
    requires -widest() <= coefficient <= widest(), scale > 77,
    ensures whole_of(coefficient, scale) == 0,
{
    assert(tens(77) > 57896044618658097711785492504343953926634992332820282019728792003956564819968int) by (compute_only);
    tens_rise(77, scale as nat);
    let (size, power) = (if coefficient < 0 { -coefficient } else { coefficient }, tens(scale as nat));
    assert(size / power == 0) by (nonlinear_arith) requires 0 <= size < power;
}

/// Thirty-nine zeros after a digit are past the signed 128-bit integers.
proof fn past_the_integers(coefficient: int, scale: int)
    requires coefficient != 0, scale < -38,
    ensures whole_of(coefficient, scale) < i128::MIN || whole_of(coefficient, scale) > i128::MAX,
{
    assert(tens(39) > 170141183460469231731687303715884105728int) by (compute_only);
    tens_rise(39, (-scale) as nat);
    let power = tens((-scale) as nat);
    if coefficient < 0 {
        assert(coefficient * power <= -power) by (nonlinear_arith) requires coefficient <= -1, power >= 1;
    } else {
        assert(coefficient * power >= power) by (nonlinear_arith) requires coefficient >= 1, power >= 1;
    }
}

}

/// How a coefficient that is not zero gives the whole part of a decimal of this scale.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        forall|coefficient: int| coefficient != 0 && -widest() <= coefficient <= widest() ==>
            #[trigger] gives(out, coefficient, scale as int),
        out matches WholePart::Over(power) ==> power <= 77,
        out matches WholePart::Times(power) ==> power <= 38,
))]
pub fn whole_part(scale: i32) -> WholePart {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|coefficient: int| coefficient != 0 && -widest() <= coefficient <= widest() && scale > 77 implies
            #[trigger] gives(WholePart::Zero, coefficient, scale as int) by {
            a_fraction_alone(coefficient, scale as int);
        }
        assert forall|coefficient: int| coefficient != 0 && scale < -38 implies
            #[trigger] gives(WholePart::Outside, coefficient, scale as int) by {
            past_the_integers(coefficient, scale as int);
        }
    }
    if scale > 77 {
        WholePart::Zero
    } else if scale >= 0 {
        WholePart::Over(scale as u32)
    } else if scale >= -38 {
        WholePart::Times((-scale) as u32)
    } else {
        WholePart::Outside
    }
}

/// The whole part of `coefficient / 10^scale`, or `None` where 128 bits do not hold it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(whole) ==> whole == whole_of(coefficient as int, scale as int),
        out is None ==> whole_of(coefficient as int, scale as int) < i128::MIN || whole_of(coefficient as int, scale as int) > i128::MAX,
))]
pub fn truncated_whole(coefficient: i128, scale: i32) -> Option<i128> {
    #[cfg(verus_keep_ghost)]
    proof! {
        let c = coefficient as int;
        assert(tens(0) == 1);
        assert(c / 1 == c && (-c) / 1 == -c) by (nonlinear_arith);
        let power = tens(size(scale as int) as nat);
        tens_rise(0, size(scale as int) as nat);
        assert(0int / power == 0 && 0 * power == 0) by (nonlinear_arith) requires power >= 1;
    }
    if coefficient == 0 || scale == 0 {
        return Some(coefficient);
    }
    match whole_part(scale) {
        WholePart::Zero => {
            #[cfg(verus_keep_ghost)]
            proof! { assert(gives(WholePart::Zero, coefficient as int, scale as int)); }
            Some(0)
        }
        WholePart::Outside => {
            #[cfg(verus_keep_ghost)]
            proof! { assert(gives(WholePart::Outside, coefficient as int, scale as int)); }
            None
        }
        WholePart::Times(power) => {
            #[cfg(verus_keep_ghost)]
            proof! { assert(gives(WholePart::Times(power), coefficient as int, scale as int)); }
            times(coefficient, power)
        }
        WholePart::Over(power) => {
            #[cfg(verus_keep_ghost)]
            proof! { assert(gives(WholePart::Over(power), coefficient as int, scale as int)); }
            let sized: u128 = if coefficient < 0 { (-(coefficient + 1)) as u128 + 1 } else { coefficient as u128 };
            let whole = match times(1, power) {
                Some(by) => {
                    #[cfg(verus_keep_ghost)]
                    proof! {
                        tens_rise(0, power as nat);
                        assert(1 * tens(power as nat) == tens(power as nat)) by (nonlinear_arith);
                    }
                    sized / (by as u128)
                }
                None => {
                    // The power is past 2^127, and only the least integer has that size.
                    #[cfg(verus_keep_ghost)]
                    proof! {
                        assert(1 * tens(power as nat) == tens(power as nat)) by (nonlinear_arith);
                        assert(tens(38) == 100000000000000000000000000000000000000int) by (compute_only);
                        assert(tens(39) == 1000000000000000000000000000000000000000int) by (compute_only);
                        if power <= 38 { tens_rise(power as nat, 38); } else { tens_rise(39, power as nat); }
                        let (s, p) = (sized as int, tens(power as nat));
                        assert(s / p == 0) by (nonlinear_arith) requires 0 <= s < p;
                    }
                    0
                }
            };
            #[cfg(verus_keep_ghost)]
            proof! {
                tens_rise(0, power as nat);
                let (s, p) = (sized as int, tens(power as nat));
                lemma_fundamental_div_mod(s, p);
                lemma_mod_pos_bound(s, p);
                assert(0 <= s / p <= s) by (nonlinear_arith) requires s == p * (s / p) + s % p, 0 <= s % p, p >= 1, s >= 0;
            }
            if coefficient >= 0 {
                Some(whole as i128)
            } else if whole == 170_141_183_460_469_231_731_687_303_715_884_105_728 {
                Some(i128::MIN)
            } else {
                Some(-(whole as i128))
            }
        }
    }
}

/// The integer nearest to `coefficient / 10^scale`, a half away from zero, or `None` where 128 bits do not hold it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(whole) ==> is_nearest(coefficient as int, scale as int, whole as int),
        out is None ==> scale < 0 && {
            let whole = coefficient * tens((-scale) as nat);
            whole < i128::MIN || whole > i128::MAX
        },
))]
pub fn nearest_whole(coefficient: i128, scale: i32) -> Option<i128> {
    #[cfg(verus_keep_ghost)]
    proof! { assert(tens(0) == 1); }
    if scale > 0 { Some(rounded_over(coefficient, scale as u32)) } else { times(coefficient, (-(scale as i64)) as u32) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(whole) ==> whole == coefficient * tens(power as nat),
        out is None ==> coefficient * tens(power as nat) < i128::MIN || coefficient * tens(power as nat) > i128::MAX,
))]
fn times(coefficient: i128, power: u32) -> Option<i128> {
    let (mut whole, mut left) = (coefficient, power);
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant whole * tens(left as nat) == coefficient * tens(power as nat),
        decreases left,
    ))]
    while left > 0 {
        #[cfg(verus_keep_ghost)]
        proof! {
            tens_rise(0, (left - 1) as nat);
            let (w, t, u) = (whole as int, tens(left as nat), tens((left - 1) as nat));
            assert(t == 10 * u);
            assert(w * t == (w * 10) * u) by (nonlinear_arith) requires t == 10 * u;
            assert(w == 0 ==> w * t == 0) by (nonlinear_arith);
            assert(w * 10 > i128::MAX ==> w * t > i128::MAX) by (nonlinear_arith) requires t == 10 * u, u >= 1;
            assert(w * 10 < i128::MIN ==> w * t < i128::MIN) by (nonlinear_arith) requires t == 10 * u, u >= 1;
        }
        if whole == 0 {
            return Some(0);
        }
        if whole > 17014118346046923173168730371588410572 || whole < -17014118346046923173168730371588410572 {
            return None;
        }
        whole = whole * 10;
        left = left - 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(tens(0) == 1); }
    Some(whole)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires scale > 0,
    ensures is_nearest(coefficient as int, scale as int, out as int),
))]
fn rounded_over(coefficient: i128, scale: u32) -> i128 {
    let sized: u128 = if coefficient < 0 { (-(coefficient + 1)) as u128 + 1 } else { coefficient as u128 };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(tens(1) == 10) by (compute_only);
        assert(tens(38) == 100000000000000000000000000000000000000int) by (compute_only);
        assert(tens(39) == 1000000000000000000000000000000000000000int) by (compute_only);
        tens_rise(1, scale as nat);
    }
    if scale > 38 {
        // Twice 2^127 is less than 10^39.
        #[cfg(verus_keep_ghost)]
        proof! {
            tens_rise(39, scale as nat);
            let p = tens(scale as nat);
            assert(p * (2 * 0 - 1) == -p && p * (2 * 0 + 1) == p) by (nonlinear_arith);
            assert(rounds(sized as int, p, 0));
        }
        return 0;
    }
    let (mut by, mut power): (u128, u32) = (1, 0);
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            power <= scale <= 38,
            by == tens(power as nat),
            tens(38) == 100000000000000000000000000000000000000int,
        decreases scale - power,
    ))]
    while power < scale {
        #[cfg(verus_keep_ghost)]
        proof! {
            tens_rise((power + 1) as nat, 38);
            assert(tens((power + 1) as nat) == 10 * tens(power as nat));
        }
        by = by * 10;
        power = power + 1;
    }
    let (whole, rest) = (sized / by, sized % by);
    #[cfg(verus_keep_ghost)]
    proof! {
        let (s, b, w, r) = (sized as int, by as int, whole as int, rest as int);
        lemma_fundamental_div_mod(s, b);
        lemma_mod_pos_bound(s, b);
        assert(10 * w <= s) by (nonlinear_arith) requires s == b * w + r, b >= 10, r >= 0, s >= 0;
        assert(b * (2 * w - 1) == 2 * (b * w) - b && b * (2 * w + 1) == 2 * (b * w) + b
            && b * (2 * w + 3) == 2 * (b * w) + 3 * b) by (nonlinear_arith);
        assert(2 * r < b ==> rounds(s, b, w));
        assert(2 * r >= b ==> rounds(s, b, w + 1)) by {
            assert(2 * (w + 1) - 1 == 2 * w + 1 && 2 * (w + 1) + 1 == 2 * w + 3);
        }
        assert(s == 0 ==> w == 0 && r == 0) by (nonlinear_arith) requires s == b * w + r, b >= 10, 0 <= r, 0 <= w;
    }
    let nearest = if rest >= by - rest { whole + 1 } else { whole };
    if coefficient < 0 { -(nearest as i128) } else { nearest as i128 }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::{nearest_whole, truncated_whole};

    #[test]
    fn a_whole_part_drops_the_fraction_and_a_wide_product_has_none() {
        for (coefficient, scale, whole) in [
            (29, 1, Some(2)), (-29, 1, Some(-2)), (0, i32::MIN, Some(0)), (0, 40, Some(0)), (i128::MIN, 0, Some(i128::MIN)),
            (i128::MAX, 38, Some(1)), (i128::MIN, 39, Some(0)), (i128::MIN, 78, Some(0)), (7, -3, Some(7000)), (2, -38, None), (7, -39, None),
        ] {
            assert_eq!(truncated_whole(coefficient, scale), whole, "{coefficient} at {scale}");
        }
    }

    #[test]
    fn a_half_goes_away_from_zero_and_a_wide_product_has_no_answer() {
        for (coefficient, scale, whole) in [
            (25, 1, Some(3)), (-25, 1, Some(-3)), (24, 1, Some(2)), (-24, 1, Some(-2)), (-4, 1, Some(0)), (0, 40, Some(0)),
            (i128::MAX, 38, Some(2)), (i128::MIN, 38, Some(-2)), (i128::MIN, 39, Some(0)), (7, -3, Some(7000)),
            (1, -38, Some(10i128.pow(38))), (1, -39, None), (-2, -38, None), (0, i32::MIN, Some(0)), (i128::MIN, 0, Some(i128::MIN)),
        ] {
            assert_eq!(nearest_whole(coefficient, scale), whole, "{coefficient} at {scale}");
        }
    }
}
