//! The exact order of a decimal and a binary64 value.
//!
//! The signs, a zero, an infinity and a NaN decide without the scale (`by_sign`). Any other pair compares as two decimals:
//! a finite float is `odd * 2^e` (`parts`), and `2^-k` is `5^k * 10^-k` (`halves_are_decimals`), so every finite float has
//! an exact decimal, which `crate::decimal_order::numerals` reads. No float is rounded and no decimal is.

#![allow(unexpected_cfgs)]

use crate::float_bits;
use crate::truth::Order;

#[cfg(verus_keep_ghost)]
use crate::decimal_order::{ten_to, ten_to_positive};
#[cfg(verus_keep_ghost)]
use crate::float_bits::{field_of, fraction_of, magnitude_of, not_number, place_of, scaled_of, significand_of};
#[cfg(verus_keep_ghost)]
use crate::scalar_order::{int_order, order_scaled, scale_positive};
#[cfg(verus_keep_ghost)]
use vstd::arithmetic::div_mod::{lemma_fundamental_div_mod, lemma_mod_pos_bound};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The order of `unscaled * 10^-places` and a binary64 value: a NaN above every decimal, an infinity beyond every
/// decimal, and a finite value by its exact value (`float_bits::scaled_of` over `2^1074`).
pub open spec fn decimal_float_order(unscaled: int, places: int, bits: u64) -> Order {
    if not_number(bits) {
        Order::Less
    } else if magnitude_of(bits) == 9218868437227405312 {
        if bits < 9223372036854775808 { Order::Less } else { Order::Greater }
    } else if places >= 0 {
        int_order(unscaled * float_bits::scale(1074), scaled_of(bits) * ten_to(places as nat))
    } else {
        int_order(unscaled * ten_to((-places) as nat) * float_bits::scale(1074), scaled_of(bits))
    }
}

/// `5^exponent`.
#[verifier::opaque]
pub open spec fn five_to(exponent: nat) -> int
    decreases exponent,
{
    if exponent == 0 { 1 } else { 5 * five_to((exponent - 1) as nat) }
}

// LAW: `2^-k` is the decimal `5^k * 10^-k`, so a binary fraction has an exact decimal.
pub proof fn halves_are_decimals(k: nat)
    ensures
        ten_to(k) == five_to(k) * float_bits::scale(k),
    decreases k,
{
    reveal(five_to);
    if k > 0 {
        halves_are_decimals((k - 1) as nat);
        let (five, two) = (five_to((k - 1) as nat), float_bits::scale((k - 1) as nat) as int);
        assert(10 * (five * two) == (5 * five) * (2 * two)) by (nonlinear_arith);
    }
}

/// The sign of a finite value is its sign bit's, and only the two zeros are zero.
pub proof fn float_sign(bits: u64)
    requires
        magnitude_of(bits) < 9218868437227405312,
    ensures
        magnitude_of(bits) == 0 ==> scaled_of(bits) == 0,
        magnitude_of(bits) != 0 && bits < 9223372036854775808 ==> scaled_of(bits) > 0,
        magnitude_of(bits) != 0 && bits >= 9223372036854775808 ==> scaled_of(bits) < 0,
{
    let magnitude = magnitude_of(bits) as int;
    lemma_fundamental_div_mod(magnitude, 4503599627370496);
    lemma_mod_pos_bound(magnitude, 4503599627370496);
    assert(magnitude == field_of(bits) * 4503599627370496 + fraction_of(bits));
    let (significand, factor) = (significand_of(bits), float_bits::scale(place_of(bits)));
    scale_positive(place_of(bits));
    assert(significand == 0 ==> significand * factor == 0) by (nonlinear_arith);
    assert(significand > 0 ==> significand * factor > 0) by (nonlinear_arith)
        requires
            factor >= 1,
    ;
}

/// Where the signs differ, or the float is a zero, they give the order at every scale.
proof fn signs_decide(unscaled: int, places: int, bits: u64)
    requires
        magnitude_of(bits) < 9218868437227405312,
    ensures
        scaled_of(bits) == 0 ==> decimal_float_order(unscaled, places, bits) == int_order(unscaled, 0),
        scaled_of(bits) > 0 && unscaled <= 0 ==> decimal_float_order(unscaled, places, bits) == Order::Less,
        scaled_of(bits) < 0 && unscaled >= 0 ==> decimal_float_order(unscaled, places, bits) == Order::Greater,
{
    let (whole, float) = (float_bits::scale(1074) as int, scaled_of(bits));
    scale_positive(1074);
    if places >= 0 {
        let step = ten_to(places as nat);
        ten_to_positive(places as nat);
        order_scaled(unscaled, 0, whole);
        order_scaled(float, 0, step);
        assert(0 * whole == 0 && 0 * step == 0);
    } else {
        let step = ten_to((-places) as nat);
        ten_to_positive((-places) as nat);
        order_scaled(unscaled, 0, step);
        order_scaled(unscaled * step, 0, whole);
        assert(0 * whole == 0 && 0 * step == 0);
    }
}

}

/// The order of a decimal and a float where the sign of the decimal's coefficient and the float alone decide it. `None`
/// leaves two finite numbers of one sign, neither zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        match out {
            Some(order) => forall|unscaled: int, places: int| int_order(unscaled, 0) == sign
                ==> #[trigger] decimal_float_order(unscaled, places, bits) == order,
            None => 0 < magnitude_of(bits) < 9218868437227405312
                && sign == if bits < 9223372036854775808 { Order::Greater } else { Order::Less },
        },
))]
pub fn by_sign(sign: Order, bits: u64) -> Option<Order> {
    #[cfg(verus_keep_ghost)]
    proof! { float_bits::arithmetic(bits); };
    if float_bits::is_nan(bits) {
        return Some(Order::Less);
    }
    let negative = bits >= 0x8000_0000_0000_0000;
    let magnitude = if negative { bits - 0x8000_0000_0000_0000 } else { bits };
    #[cfg(verus_keep_ghost)]
    proof! { assert(magnitude as nat == magnitude_of(bits)); };
    if magnitude == 0x7ff0_0000_0000_0000 {
        return Some(if negative { Order::Greater } else { Order::Less });
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        float_sign(bits);
        assert forall|unscaled: int, places: int| int_order(unscaled, 0) == sign implies
            (scaled_of(bits) == 0 ==> #[trigger] decimal_float_order(unscaled, places, bits) == sign)
            && (scaled_of(bits) > 0 && !(sign is Greater) ==> decimal_float_order(unscaled, places, bits) == Order::Less)
            && (scaled_of(bits) < 0 && !(sign is Less) ==> decimal_float_order(unscaled, places, bits) == Order::Greater)
        by {
            signs_decide(unscaled, places, bits);
        }
    };
    if magnitude == 0 {
        return Some(sign);
    }
    match (sign, negative) {
        (Order::Greater, false) | (Order::Less, true) => None,
        (_, false) => Some(Order::Less),
        (_, true) => Some(Order::Greater),
    }
}

/// The size of a finite nonzero float as `significand * 2^(place - 1074)`, with the twos of the significand moved into the
/// place, which keeps the exact decimal short.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        0 < magnitude_of(bits) < 9218868437227405312,
    ensures
        out.1 <= 4000,
        out.0 as int * float_bits::scale(out.1 as nat) == if bits < 9223372036854775808 { scaled_of(bits) } else { -scaled_of(bits) },
))]
pub fn parts(bits: u64) -> (u64, u64) {
    let magnitude = if bits >= 0x8000_0000_0000_0000 { bits - 0x8000_0000_0000_0000 } else { bits };
    let field = magnitude / 0x0010_0000_0000_0000;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(magnitude as nat == magnitude_of(bits));
        lemma_fundamental_div_mod(magnitude as int, 0x0010_0000_0000_0000);
        lemma_mod_pos_bound(magnitude as int, 0x0010_0000_0000_0000);
        assert(field * 0x0010_0000_0000_0000 <= magnitude < field * 0x0010_0000_0000_0000 + 0x0010_0000_0000_0000);
        assert(field <= 2046);
    };
    let fraction = magnitude - field * 0x0010_0000_0000_0000;
    let mut significand = if field == 0 { fraction } else { fraction + 0x0010_0000_0000_0000 };
    let mut place = if field == 0 { 0 } else { field - 1 };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(field as nat == field_of(bits));
        assert(fraction as nat == fraction_of(bits));
        assert(significand as nat == significand_of(bits));
        assert(place as nat == place_of(bits));
    };
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            significand > 0,
            place <= 4000,
            significand as int * float_bits::scale(place as nat) == significand_of(bits) * float_bits::scale(place_of(bits)),
        decreases significand,
    ))]
    while significand % 2 == 0 && place < 4000 {
        let half = significand / 2;
        #[cfg(verus_keep_ghost)]
        proof! {
            let factor = float_bits::scale(place as nat) as int;
            assert(float_bits::scale((place + 1) as nat) == 2 * factor);
            assert(significand as int * factor == half as int * (2 * factor)) by (nonlinear_arith)
                requires
                    significand as int == 2 * half as int,
            ;
        };
        significand = half;
        place += 1;
    }
    (significand, place)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn the_sign_decides_beside_a_zero_an_infinity_a_nan_and_a_number_of_the_other_sign() {
        let (less, equal, greater) = (Order::Less, Order::Equal, Order::Greater);
        for sign in [less, equal, greater] {
            assert_eq!(by_sign(sign, 0.0_f64.to_bits()), Some(sign));
            assert_eq!(by_sign(sign, (-0.0_f64).to_bits()), Some(sign));
            assert_eq!(by_sign(sign, f64::NAN.to_bits()), Some(less));
            assert_eq!(by_sign(sign, f64::INFINITY.to_bits()), Some(less));
            assert_eq!(by_sign(sign, f64::NEG_INFINITY.to_bits()), Some(greater));
        }
        assert_eq!((by_sign(equal, 1.5_f64.to_bits()), by_sign(greater, 1.5_f64.to_bits())), (Some(less), None));
        assert_eq!((by_sign(equal, (-1.5_f64).to_bits()), by_sign(less, (-1.5_f64).to_bits())), (Some(greater), None));
    }

    #[test]
    fn the_parts_of_a_float_are_its_size() {
        assert_eq!(parts(1.0_f64.to_bits()), (1, 1074));
        assert_eq!(parts((-0.5_f64).to_bits()), (1, 1073));
        assert_eq!(parts(6.0_f64.to_bits()), (3, 1075));
        assert_eq!(parts(f64::from_bits(1).to_bits()), (1, 0));
        assert_eq!(parts(f64::MAX.to_bits()), ((1 << 53) - 1, 2045));
    }
}
