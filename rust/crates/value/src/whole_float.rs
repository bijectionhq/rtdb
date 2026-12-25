//! The whole part of a float and the integer nearest to it, read from its bits with nothing rounded on the way.
//!
//! A finite float times 2^1074 is an integer (`float_bits::scaled_of`), so an integer `n` stands there as `n * one()`.
//! [`split`] gives the size of a float as a whole number and says where the rest lies against a half. [`truncated`] drops
//! the rest, and [`nearest`] takes the nearest integer, the even one at a half.

#![allow(unexpected_cfgs)]

use crate::{nearest_integer::{Tie, takes_next}, scalar_order::integers, truth::Order};
#[cfg(verus_keep_ghost)]
use crate::{
    float_bits::{field_of, fraction_of, magnitude_of, place_of, scale, scale_pow2, scaled_of, significand_of},
    scalar_order::{int_order, order_scaled, scale_adds, scale_grows, scale_positive},
};
#[cfg(verus_keep_ghost)]
use vstd::{
    arithmetic::{div_mod::{lemma_fundamental_div_mod, lemma_mod_pos_bound}, power2::pow2},
    bits::{lemma_u128_shl_is_mul, lemma_u64_shl_is_mul},
    prelude::*,
};

/// 2^127, the size of the least signed integer of 128 bits.
const EDGE: u128 = 170_141_183_460_469_231_731_687_303_715_884_105_728;

#[cfg(verus_keep_ghost)]
verus! {

/// The integer 1 on the scale of `scaled_of`.
pub open spec fn one() -> int { scale(1074) as int }

pub open spec fn is_finite(bits: u64) -> bool { magnitude_of(bits) < 9218868437227405312 }

pub open spec fn size_of(bits: u64) -> int { significand_of(bits) as int * scale(place_of(bits)) as int }

/// `n` is `scaled` without its fraction, so never further from zero.
pub open spec fn truncates(scaled: int, n: int) -> bool {
    if scaled >= 0 { n * one() <= scaled < (n + 1) * one() } else { (n - 1) * one() < scaled <= n * one() }
}

/// No integer is nearer to `scaled` than `n`, and `n` is even where another is as near.
pub open spec fn is_nearest_even(scaled: int, n: int) -> bool {
    &&& (2 * n - 1) * one() <= 2 * scaled <= (2 * n + 1) * one()
    &&& 2 * scaled == (2 * n - 1) * one() || 2 * scaled == (2 * n + 1) * one() ==> n % 2 == 0
}

pub open spec fn splits(size: int, whole: int, rest: Order) -> bool {
    &&& whole * one() <= size < (whole + 1) * one()
    &&& rest == int_order(2 * (size - whole * one()), one())
}

proof fn grows(a: int, b: int, c: int)
    requires a <= b, c >= 0,
    ensures a * c <= b * c,
{
    assert(a * c <= b * c) by (nonlinear_arith) requires a <= b, c >= 0;
}

/// The integers beside `n`, and the opposite one, on the scale of `one()`.
proof fn beside(n: int)
    ensures
        one() >= 1,
        (n + 1) * one() == n * one() + one(),
        (n - 1) * one() == n * one() - one(),
        (2 * n + 1) * one() == 2 * (n * one()) + one(),
        (2 * n - 1) * one() == 2 * (n * one()) - one(),
        (-n) * one() == -(n * one()),
{
    scale_positive(1074);
    let c = one();
    assert((n + 1) * c == n * c + c && (n - 1) * c == n * c - c && (2 * n + 1) * c == 2 * (n * c) + c
        && (2 * n - 1) * c == 2 * (n * c) - c && (-n) * c == -(n * c)) by (nonlinear_arith);
}

} // verus!

/// The size of a float as its whole part and the order of the rest against a half, or `None` for a NaN, an infinity and
/// a size from 2^128 on.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some((whole, rest)) ==> is_finite(bits) && splits(size_of(bits), whole as int, rest),
        out is None ==> !is_finite(bits) || size_of(bits) >= 340282366920938463463374607431768211456 * one(),
))]
fn split(bits: u64) -> Option<(u128, Order)> {
    let magnitude = if bits >= 0x8000_0000_0000_0000 { bits - 0x8000_0000_0000_0000 } else { bits };
    #[cfg(verus_keep_ghost)]
    proof! { assert(magnitude as nat == magnitude_of(bits)); }
    if magnitude >= 0x7ff0_0000_0000_0000 {
        return None;
    }
    let field = magnitude / 0x0010_0000_0000_0000;
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_fundamental_div_mod(magnitude as int, 0x0010_0000_0000_0000);
        lemma_mod_pos_bound(magnitude as int, 0x0010_0000_0000_0000);
        assert(field * 0x0010_0000_0000_0000 <= magnitude < field * 0x0010_0000_0000_0000 + 0x0010_0000_0000_0000);
        assert(field <= 2046);
    }
    let fraction = magnitude - field * 0x0010_0000_0000_0000;
    let significand = if field == 0 { fraction } else { fraction + 0x0010_0000_0000_0000 };
    let place = if field == 0 { 0 } else { field - 1 };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(field as nat == field_of(bits));
        assert(fraction as nat == fraction_of(bits));
        assert(significand as nat == significand_of(bits));
        assert(place as nat == place_of(bits));
        scale_positive(1074);
        scale_positive(place as nat);
    }
    if place >= 1074 {
        // The size is the integer `significand * 2^shift`.
        let shift = place - 1074;
        #[cfg(verus_keep_ghost)]
        proof! {
            let factor = scale(shift as nat) as int;
            scale_adds(1074, shift as nat);
            assert(1074 + (shift as nat) == place as nat);
            assert(size_of(bits) == (significand as int * factor) * one()) by (nonlinear_arith)
                requires size_of(bits) == significand as int * (scale(place as nat) as int), scale(place as nat) as int == one() * factor;
        }
        if shift > 75 {
            #[cfg(verus_keep_ghost)]
            proof! {
                let factor = scale(shift as nat) as int;
                scale_grows(76, shift as nat);
                assert(scale(76) == 75557863725914323419136) by (compute_only);
                assert(significand as int * factor >= 340282366920938463463374607431768211456) by (nonlinear_arith)
                    requires significand >= 4503599627370496, factor >= 75557863725914323419136;
                grows(340282366920938463463374607431768211456, significand as int * factor, one());
            }
            return None;
        }
        let wide = significand as u128;
        let by = shift as u128;
        #[cfg(verus_keep_ghost)]
        proof! {
            let factor = scale(shift as nat) as int;
            scale_grows(shift as nat, 75);
            assert(scale(75) == 37778931862957161709568) by (compute_only);
            scale_pow2(shift as nat);
            assert(wide as int * factor <= u128::MAX) by (nonlinear_arith)
                requires wide < 9007199254740992, 0 <= factor <= 37778931862957161709568;
            lemma_u128_shl_is_mul(wide, by);
            beside(wide as int * factor);
        }
        Some((wide << by, Order::Less))
    } else {
        // One is `2^drop` times what the significand counts.
        let drop = 1074 - place;
        #[cfg(verus_keep_ghost)]
        proof! {
            scale_adds(place as nat, drop as nat);
            assert((place as nat) + (drop as nat) == 1074);
        }
        if drop > 53 {
            #[cfg(verus_keep_ghost)]
            proof! {
                let (unit, factor) = (scale(place as nat) as int, scale(drop as nat) as int);
                scale_grows(54, drop as nat);
                assert(scale(54) == 18014398509481984) by (compute_only);
                assert(0 <= 2 * (significand as int * unit) < unit * factor) by (nonlinear_arith)
                    requires significand < 9007199254740992, unit >= 1, factor >= 18014398509481984;
            }
            return Some((0, Order::Less));
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            scale_grows(drop as nat, 53);
            assert(scale(53) == 9007199254740992) by (compute_only);
            scale_pow2(drop as nat);
            scale_positive(drop as nat);
            assert(1 * pow2(drop as nat) == pow2(drop as nat)) by (nonlinear_arith);
            lemma_u64_shl_is_mul(1, drop);
        }
        let power = 1u64 << drop;
        let (whole, rest) = (significand / power, significand % power);
        #[cfg(verus_keep_ghost)]
        proof! {
            let (unit, factor, w, r) = (scale(place as nat) as int, scale(drop as nat) as int, whole as int, rest as int);
            assert(power as int == factor);
            lemma_fundamental_div_mod(significand as int, factor);
            lemma_mod_pos_bound(significand as int, factor);
            assert(size_of(bits) == w * one() + r * unit) by (nonlinear_arith)
                requires size_of(bits) == significand as int * unit, one() == unit * factor, significand as int == factor * w + r;
            assert(0 <= r * unit < one()) by (nonlinear_arith) requires 0 <= r < factor, one() == unit * factor, unit >= 1;
            assert((2 * r) * unit == 2 * (r * unit) && factor * unit == unit * factor) by (nonlinear_arith);
            order_scaled(2 * r, factor, unit);
            beside(w);
        }
        Some((whole as u128, integers(rest as i128 * 2, power as i128)))
    }
}

/// The float without its fraction, or `None` for a NaN, an infinity and what 128 bits do not hold.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(n) ==> is_finite(bits) && truncates(scaled_of(bits), n as int),
        out is None ==> !is_finite(bits) || scaled_of(bits) >= EDGE * one() || scaled_of(bits) <= -((EDGE + 1) * one()),
))]
pub fn truncated(bits: u64) -> Option<i128> {
    let (whole, _) = match split(bits) {
        Some(parts) => parts,
        None => {
            #[cfg(verus_keep_ghost)]
            proof! {
                scale_positive(1074);
                grows(EDGE as int + 1, 340282366920938463463374607431768211456, one());
                grows(EDGE as int, 340282366920938463463374607431768211456, one());
            }
            return None;
        }
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        beside(whole as int);
        beside(-(whole as int));
        if whole >= EDGE { grows(EDGE as int, whole as int, one()); }
        if whole > EDGE { grows(EDGE as int + 1, whole as int, one()); }
        if whole >= 1 { grows(1, whole as int, one()); }
        assert(whole == 0 ==> whole as int * one() == 0) by (nonlinear_arith);
    }
    if bits < 0x8000_0000_0000_0000 {
        if whole >= EDGE { None } else { Some(whole as i128) }
    } else if whole > EDGE {
        None
    } else if whole == EDGE {
        Some(i128::MIN)
    } else {
        Some(-(whole as i128))
    }
}

/// The integer nearest to the float, or `None` for a NaN, an infinity and where its size is 2^127 or more.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(n) ==> is_finite(bits) && is_nearest_even(scaled_of(bits), n as int),
        out is None ==> !is_finite(bits) || 2 * size_of(bits) >= (2 * EDGE - 1) * one(),
))]
pub fn nearest(bits: u64) -> Option<i128> {
    let (whole, rest) = match split(bits) {
        Some(parts) => parts,
        None => {
            #[cfg(verus_keep_ghost)]
            proof! {
                scale_positive(1074);
                grows(2 * EDGE - 1, 340282366920938463463374607431768211456, one());
                assert(340282366920938463463374607431768211456 * one() >= 0) by (nonlinear_arith) requires one() >= 1;
            }
            return None;
        }
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        beside(whole as int);
        beside(whole as int + 1);
        beside(EDGE as int);
        if whole >= EDGE { grows(EDGE as int, whole as int, one()); }
        if whole + 1 >= EDGE { grows(EDGE as int, whole as int + 1, one()); }
    }
    if whole >= EDGE {
        return None;
    }
    let size = if takes_next(rest, Tie::Even, whole % 2 == 1) { whole + 1 } else { whole };
    #[cfg(verus_keep_ghost)]
    proof! {
        beside(size as int);
        beside(-(size as int));
    }
    if size >= EDGE {
        None
    } else if bits < 0x8000_0000_0000_0000 {
        Some(size as i128)
    } else {
        Some(-(size as i128))
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::{nearest, truncated};

    #[test]
    fn a_float_is_cut_and_rounded_from_its_exact_value() {
        for (number, cut, near) in [
            (0.0, 0, 0), (5e-324, 0, 0), (0.49999999999999994, 0, 0), (0.5, 0, 0), (0.75, 0, 1), (1.5, 1, 2), (2.5, 2, 2), (3.5, 3, 4),
            (4503599627370497.5, 4503599627370497, 4503599627370498), (9007199254740992.0, 1 << 53, 1 << 53),
            (2f64.powi(126), 1 << 126, 1 << 126),
        ] {
            assert_eq!((truncated(f64::to_bits(number)), nearest(f64::to_bits(number))), (Some(cut), Some(near)), "{number}");
            assert_eq!((truncated(f64::to_bits(-number)), nearest(f64::to_bits(-number))), (Some(-cut), Some(-near)), "-{number}");
        }
        for number in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, 2f64.powi(127), -2f64.powi(128), f64::MAX] {
            assert_eq!((truncated(number.to_bits()), nearest(number.to_bits())), (None, None), "{number}");
        }
        let least = (-2f64.powi(127)).to_bits();
        assert_eq!((truncated(least), nearest(least)), (Some(i128::MIN), None));
    }
}
