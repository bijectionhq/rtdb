//! The one order of integers, decimals and doubles.
//!
//! Each number has a [`height`]: its exact value as a fraction, or a place beyond all values for an infinity and a NaN. No
//! number is rounded to the type of another, so 2^53 + 1 lies above the double 2^53 and a decimal beside a double keeps
//! its last digit. LAW `numbers_stand_in_one_order`: numbers of the three types stand in one total order.
//!
//! [`compare`] decides by the height. Where a coefficient leaves `i128` it asks the caller to write a big integer
//! ([`Part`]) and compares the digits.

#![allow(unexpected_cfgs)]

#[path = "number_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod number_step;
use number_step as step;

use super::key::DecimalCoeff;
use {
    rtdb_scalar::{decimal_order, float_as_decimal, native_order},
    rtdb_value::scalar_order,
    rtdb_scalar::truth::Order,
};
#[cfg(verus_keep_ghost)]
use super::{coefficient::worth, key::{OrderKey, TotalF64, is_number}, node::{KeyHead, Rest, place_rule}};
#[cfg(verus_keep_ghost)]
use {rtdb_scalar::{
    decimal_order::{numeral, ten_to, ten_to_add, ten_to_positive, text_value},
    float_as_decimal::{decimal_float_order, five_to, float_sign, halves_are_decimals},
}, rtdb_value::{
    float_bits::{self, field_of, fraction_of, magnitude_of, not_number, place_of, scale, scaled_of, significand_of},
    scalar_order::{int_float_order, int_order, key_order, order_scaled, reverse_order, scale_adds, scale_grows, scale_positive},
}, crate::tree::{chains, exchanges}};
#[cfg(verus_keep_ghost)]
use vstd::{float::FloatBitsProperties, prelude::*};

/// A number as [`compare`] reads it. A double is given by its bits.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Number<'k, 'a> {
    Integer(i128),
    Decimal(&'k DecimalCoeff<'a>, i32),
    Double(u64),
}

/// A big integer whose decimal digits [`compare`] asks for.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Part<'k, 'a> {
    Integer(i128),
    Coefficient(&'k DecimalCoeff<'a>),
    /// `significand` times a power of five or of two.
    Product { significand: u64, negative: bool, of_five: bool, times: u64 },
}

#[cfg(verus_keep_ghost)]
verus! {

/// 0 is negative infinity, 1 a value, 2 infinity and 3 a NaN. A value is the second field over the third.
pub type Height = (int, int, int);

pub open spec fn heights(a: Height, b: Height) -> Order {
    if a.0 != b.0 { int_order(a.0, b.0) } else { int_order(a.1 * b.2, b.1 * a.2) }
}

pub open spec fn decimal_height(unscaled: int, places: int) -> Height {
    if places >= 0 { (1, unscaled, ten_to(places as nat)) } else { (1, unscaled * ten_to((-places) as nat), 1) }
}

pub open spec fn double_height(bits: u64) -> Height {
    if not_number(bits) { (3, 0, 1) }
    else if magnitude_of(bits) == 9218868437227405312 { (if bits < 9223372036854775808 { 2 } else { 0 }, 0, 1) }
    else { (1, scaled_of(bits), scale(1074) as int) }
}

pub open spec fn height(number: Number<'_, '_>) -> Height {
    match number {
        Number::Integer(value) => (1, value as int, 1),
        Number::Decimal(unscaled, places) => decimal_height(worth(*unscaled), places as int),
        Number::Double(bits) => double_height(bits),
    }
}

/// The number is no negative zero, which `TotalF64::new` turns into the other one.
pub open spec fn one_zero(number: Number<'_, '_>) -> bool { number matches Number::Double(bits) ==> bits != 9223372036854775808 }

pub open spec fn part_worth(part: Part<'_, '_>) -> int {
    match part {
        Part::Integer(value) => value as int,
        Part::Coefficient(coefficient) => worth(*coefficient),
        Part::Product { significand, negative, of_five, times } => {
            let size = significand * if of_five { five_to(times as nat) } else { scale(times as nat) as int };
            if negative { -size } else { size }
        },
    }
}

impl TotalF64 {
    pub closed spec fn bits(self) -> u64 { self.0.to_bits_spec() }
}

pub open spec fn key_height(key: OrderKey<'_>) -> Height {
    match key {
        OrderKey::Int(value) => (1, value as int, 1),
        OrderKey::Decimal { unscaled, scale } => decimal_height(worth(unscaled), scale as int),
        OrderKey::Float(double) => double_height(double.bits()),
        _ => (0, 0, 1),
    }
}

/// `rest` orders two numbers that are not both integers by their heights, as [`compare`] does.
pub open spec fn reads_heights<'a>(rest: Rest<'a>) -> bool {
    forall|a: OrderKey<'a>, b: OrderKey<'a>| is_number(a) && is_number(b) && !(a is Int && b is Int)
        ==> #[trigger] rest(a, b) == heights(key_height(a), key_height(b))
}

proof fn heights_chain(a: Height, b: Height, c: Height)
    requires a.2 > 0, b.2 > 0, c.2 > 0, heights(a, b) != Order::Greater, heights(b, c) != Order::Greater,
    ensures
        heights(a, c) != Order::Greater,
        heights(a, c) == Order::Equal ==> heights(a, b) == Order::Equal && heights(b, c) == Order::Equal,
{
    if a.0 == b.0 && b.0 == c.0 {
        let (p, q) = (a.1 * b.2, b.1 * a.2);
        let (r, s) = (b.1 * c.2, c.1 * b.2);
        let (t, u) = (a.1 * c.2, c.1 * a.2);
        order_scaled(p, q, c.2);
        order_scaled(r, s, a.2);
        order_scaled(t, u, b.2);
        assert(t * b.2 == p * c.2) by (nonlinear_arith) requires t == a.1 * c.2, p == a.1 * b.2;
        assert(q * c.2 == r * a.2) by (nonlinear_arith) requires q == b.1 * a.2, r == b.1 * c.2;
        assert(u * b.2 == s * a.2) by (nonlinear_arith) requires u == c.1 * a.2, s == c.1 * b.2;
    }
}

/// Two numbers of one value stand alike beside a third.
proof fn level_heights_stand_alike(a: Height, b: Height, c: Height)
    requires a.2 > 0, b.2 > 0, c.2 > 0, heights(a, b) == Order::Equal,
    ensures heights(a, c) == heights(b, c), heights(c, a) == heights(c, b),
{
    if b.0 == c.0 {
        let (one, other) = (a.1 * c.2, c.1 * a.2);
        let (third, fourth) = (b.1 * c.2, c.1 * b.2);
        order_scaled(one, other, b.2);
        order_scaled(third, fourth, a.2);
        assert(one * b.2 == third * a.2) by (nonlinear_arith)
            requires one == a.1 * c.2, third == b.1 * c.2, a.1 * b.2 == b.1 * a.2;
        assert(other * b.2 == fourth * a.2) by (nonlinear_arith) requires other == c.1 * a.2, fourth == c.1 * b.2;
    }
}

/// The order of two decimals is that of their heights.
proof fn decimals_go_by_height(left: int, left_scale: int, right: int, right_scale: int)
    ensures
        decimal_order::decimal_order(left, left_scale, right, right_scale)
            == heights(decimal_height(left, left_scale), decimal_height(right, right_scale)),
    decreases if right_scale <= left_scale { 0int } else { 1 },
{
    broadcast use vstd::arithmetic::mul::group_mul_basics;
    assert(ten_to(0) == 1);
    if left_scale < right_scale {
        decimals_go_by_height(right, right_scale, left, left_scale);
    } else {
        let up = ten_to((left_scale - right_scale) as nat);
        if right_scale >= 0 {
            let shared = ten_to(right_scale as nat);
            ten_to_positive(right_scale as nat);
            ten_to_add((left_scale - right_scale) as nat, right_scale as nat);
            assert(((left_scale - right_scale) as nat + right_scale as nat) as nat == left_scale as nat);
            order_scaled(left, right * up, shared);
            assert(right * (up * shared) == (right * up) * shared) by (nonlinear_arith);
        } else if left_scale >= 0 {
            let (back, down) = (ten_to((-right_scale) as nat), ten_to(left_scale as nat));
            ten_to_add((-right_scale) as nat, left_scale as nat);
            assert(((-right_scale) as nat + left_scale as nat) as nat == (left_scale - right_scale) as nat);
            assert(right * (back * down) == (right * back) * down) by (nonlinear_arith);
        } else {
            let shared = ten_to((-left_scale) as nat);
            ten_to_positive((-left_scale) as nat);
            ten_to_add((left_scale - right_scale) as nat, (-left_scale) as nat);
            assert(((left_scale - right_scale) as nat + (-left_scale) as nat) as nat == (-right_scale) as nat);
            order_scaled(left, right * up, shared);
            assert(right * (up * shared) == (right * up) * shared) by (nonlinear_arith);
        }
    }
}

proof fn integers_go_by_height(left: int, right: int)
    ensures int_order(left, right) == heights((1, left, 1), (1, right, 1)),
{
    broadcast use vstd::arithmetic::mul::group_mul_basics;
}

proof fn integers_beside_doubles_go_by_height(value: int, bits: u64)
    ensures
        int_float_order(value, bits) == heights((1, value, 1), double_height(bits)),
        decimal_height(value, 0) == (1int, value, 1int),
{
    assert(ten_to(0) == 1);
}

proof fn decimals_beside_doubles_go_by_height(unscaled: int, places: int, bits: u64)
    ensures decimal_float_order(unscaled, places, bits) == heights(decimal_height(unscaled, places), double_height(bits)),
{
    broadcast use vstd::arithmetic::mul::group_mul_basics;
}

/// The size of a finite double grows with its bits.
proof fn a_larger_magnitude_is_a_larger_size(a: u64, b: u64)
    requires magnitude_of(a) < magnitude_of(b) < 9218868437227405312,
    ensures significand_of(a) * scale(place_of(a)) < significand_of(b) * scale(place_of(b)),
{
    let hidden = 4503599627370496int;
    let (small, large) = (magnitude_of(a) as int, magnitude_of(b) as int);
    vstd::arithmetic::div_mod::lemma_fundamental_div_mod(small, hidden);
    vstd::arithmetic::div_mod::lemma_fundamental_div_mod(large, hidden);
    vstd::arithmetic::div_mod::lemma_mod_pos_bound(small, hidden);
    vstd::arithmetic::div_mod::lemma_mod_pos_bound(large, hidden);
    assert(0 <= fraction_of(a) < hidden && small == field_of(a) * hidden + fraction_of(a));
    assert(0 <= fraction_of(b) < hidden && large == field_of(b) * hidden + fraction_of(b));
    assert(field_of(a) <= field_of(b));
    let (s, t) = (significand_of(a) as int, significand_of(b) as int);
    let (p, q) = (scale(place_of(a)) as int, scale(place_of(b)) as int);
    scale_positive(place_of(a));
    scale_positive(place_of(b));
    if field_of(a) == field_of(b) {
        assert(s * p < t * p) by (nonlinear_arith) requires s < t, p >= 1;
    } else if field_of(a) == 0 {
        assert(scale(0) == 1);
        assert(s < hidden && hidden <= t);
        assert(t <= t * q) by (nonlinear_arith) requires t >= 0, q >= 1;
        assert(s * p == s) by (nonlinear_arith) requires p == 1;
    } else {
        scale_grows((place_of(a) + 1) as nat, place_of(b));
        assert(scale((place_of(a) + 1) as nat) == 2 * scale(place_of(a)));
        assert(s < 2 * hidden && hidden <= t && 2 * p <= q);
        assert(s * p < t * q) by (nonlinear_arith) requires 0 <= s < 2 * hidden, 0 < hidden <= t, 1 <= p, 2 * p <= q;
    }
}

/// The order of the words of two doubles is that of their values, once there is one zero.
proof fn doubles_go_by_height(left: u64, right: u64)
    requires left != 9223372036854775808, right != 9223372036854775808,
    ensures key_order(left, right) == heights(double_height(left), double_height(right)),
{
    float_bits::arithmetic(left);
    float_bits::arithmetic(right);
    let top = 9218868437227405312nat;
    if magnitude_of(left) < top && magnitude_of(right) < top {
        float_sign(left);
        float_sign(right);
        if magnitude_of(left) < magnitude_of(right) { a_larger_magnitude_is_a_larger_size(left, right); }
        if magnitude_of(right) < magnitude_of(left) { a_larger_magnitude_is_a_larger_size(right, left); }
        scale_positive(1074);
        order_scaled(scaled_of(left), scaled_of(right), scale(1074) as int);
    }
}

pub proof fn a_height_has_a_positive_divisor(key: OrderKey<'_>)
    ensures key_height(key).2 > 0,
{
    scale_positive(1074);
    if let OrderKey::Decimal { unscaled, scale } = key {
        if scale >= 0 { ten_to_positive(scale as nat); }
    }
}

// LAW: integers, decimals and doubles stand in one total order.
pub proof fn numbers_stand_in_one_order<'a>(rest: Rest<'a>, a: OrderKey<'a>, b: OrderKey<'a>, c: OrderKey<'a>)
    requires
        reads_heights(rest),
        is_number(a), is_number(b), is_number(c),
    ensures
        exchanges(place_rule(rest), KeyHead::Key(a), KeyHead::Key(b)),
        chains(place_rule(rest), KeyHead::Key(a), KeyHead::Key(b), KeyHead::Key(c)),
{
    broadcast use vstd::arithmetic::mul::group_mul_basics;
    let rule = place_rule(rest);
    let place = |x: OrderKey<'a>, y: OrderKey<'a>| rule(KeyHead::Key(x), KeyHead::Key(y)) == Some(heights(key_height(x), key_height(y)));
    assert(place(a, b));
    assert(place(b, a));
    assert(place(b, c));
    assert(place(a, c));
    a_height_has_a_positive_divisor(a);
    a_height_has_a_positive_divisor(b);
    a_height_has_a_positive_divisor(c);
    let (one, two, three) = (key_height(a), key_height(b), key_height(c));
    assert(heights(two, one) == reverse_order(heights(one, two)));
    if heights(one, two) != Order::Greater && heights(two, three) != Order::Greater { heights_chain(one, two, three); }
}

/// `write` gives the digits of each part.
pub open spec fn writes<'k, 'a: 'k, F: Fn(Part<'k, 'a>) -> Vec<u8>>(write: F) -> bool {
    &&& forall|part: Part<'k, 'a>| #[trigger] call_requires(write, (part,))
    &&& forall|part: Part<'k, 'a>, text: Vec<u8>| #[trigger] call_ensures(write, (part,), text)
        ==> numeral(text@) && text_value(text@) == part_worth(part)
}

} // verus!

/// The order of a decimal and a double, unless it takes the digits of both.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Some(order) => order == heights(decimal_height(worth(*unscaled), places as int), double_height(bits)),
    None => 0 < magnitude_of(bits) < 9218868437227405312,
}))]
fn beside_double(unscaled: &DecimalCoeff<'_>, places: i32, bits: u64) -> Option<Order> {
    #[cfg(verus_keep_ghost)]
    proof! {
        decimals_beside_doubles_go_by_height(worth(*unscaled), places as int, bits);
        integers_beside_doubles_go_by_height(worth(*unscaled), bits);
    }
    let decided = float_as_decimal::by_sign(native_order::read(unscaled.sign()), bits);
    if step::decided(&decided) { return decided; }
    if places != 0 { return None; }
    match unscaled.as_i128() {
        Some(integer) => Some(scalar_order::int_float(integer, bits)),
        None => None,
    }
}

/// The order of two decimals whose coefficients fit `i128`, unless one leaves it at the scale of the other.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(order) ==> order == heights(
        decimal_height(worth(*left), left_places as int), decimal_height(worth(*right), right_places as int)),
))]
fn beside_decimal(left: &DecimalCoeff<'_>, left_places: i32, right: &DecimalCoeff<'_>, right_places: i32) -> Option<Order> {
    #[cfg(verus_keep_ghost)]
    proof! { decimals_go_by_height(worth(*left), left_places as int, worth(*right), right_places as int); }
    match (left.as_i128(), right.as_i128()) {
        (Some(one), Some(other)) => decimal_order::decimals(one, left_places, other, right_places),
        _ => None,
    }
}

/// The digits and the scale of a decimal that is exactly this number.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        writes(write),
        number matches Number::Double(bits) ==> 0 < magnitude_of(bits) < 9218868437227405312,
    ensures
        numeral(out.0@),
        heights(decimal_height(text_value(out.0@), out.1 as int), height(number)) == Order::Equal,
))]
fn written<'k, 'a, F: Fn(Part<'k, 'a>) -> Vec<u8>>(number: Number<'k, 'a>, write: F) -> (Vec<u8>, i64) {
    #[cfg(verus_keep_ghost)]
    proof! { assert(ten_to(0) == 1); }
    match number {
        Number::Integer(value) => (write(Part::Integer(value)), 0),
        Number::Decimal(unscaled, places) => (write(Part::Coefficient(unscaled)), step::decimal_scale(places)),
        Number::Double(bits) => {
            let (significand, place) = float_as_decimal::parts(bits);
            let (negative, of_five, times) = step::product(bits, place);
            if !of_five {
                #[cfg(verus_keep_ghost)]
                proof! {
                    scale_adds(times as nat, 1074);
                    let (size, power, whole) = (significand as int, scale(times as nat) as int, scale(1074) as int);
                    assert(times as nat + 1074 == place as nat);
                    assert((size * power) * whole == size * (power * whole)) by (nonlinear_arith);
                    assert((-(size * power)) * whole == -((size * power) * whole)) by (nonlinear_arith);
                }
                (write(Part::Product { significand, negative, of_five: false, times }), 0)
            } else {
                #[cfg(verus_keep_ghost)]
                proof! {
                    scale_adds(place as nat, times as nat);
                    halves_are_decimals(times as nat);
                    let (size, five) = (significand as int, five_to(times as nat));
                    let (power, half) = (scale(place as nat) as int, scale(times as nat) as int);
                    assert(place as nat + times as nat == 1074);
                    assert((size * five) * (power * half) == (size * power) * (five * half)) by (nonlinear_arith);
                    assert((-(size * five)) * (power * half) == -((size * five) * (power * half))) by (nonlinear_arith);
                    assert((-(size * power)) * (five * half) == -((size * power) * (five * half))) by (nonlinear_arith);
                }
                (write(Part::Product { significand, negative, of_five: true, times }), times as i64)
            }
        }
    }
}

/// The order of two numbers by their exact values. `None` says that `write` gave a text that is no numeral.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires writes(write),
    ensures one_zero(left) && one_zero(right) ==> out == Some(heights(height(left), height(right))),
))]
pub fn compare<'k, 'a, F: Fn(Part<'k, 'a>) -> Vec<u8> + Copy>(left: Number<'k, 'a>, right: Number<'k, 'a>, write: F) -> Option<Order> {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(ten_to(0) == 1);
        match (left, right) {
            (Number::Integer(a), Number::Integer(b)) => { integers_go_by_height(a as int, b as int); }
            (Number::Integer(a), Number::Double(b)) => { integers_beside_doubles_go_by_height(a as int, b); }
            (Number::Double(a), Number::Integer(b)) => { integers_beside_doubles_go_by_height(b as int, a); }
            (Number::Double(a), Number::Double(b)) => { if one_zero(left) && one_zero(right) { doubles_go_by_height(a, b); } }
            _ => {}
        }
    }
    let decided = match (left, right) {
        (Number::Integer(a), Number::Integer(b)) => Some(scalar_order::integers(a, b)),
        (Number::Integer(a), Number::Double(b)) => Some(scalar_order::int_float(a, b)),
        (Number::Double(a), Number::Integer(b)) => Some(scalar_order::reversed(scalar_order::int_float(b, a))),
        (Number::Double(a), Number::Double(b)) => Some(scalar_order::floats(a, b)),
        (Number::Integer(a), Number::Decimal(b, places)) => beside_decimal(&DecimalCoeff::I128(a), 0, b, places),
        (Number::Decimal(a, places), Number::Integer(b)) => beside_decimal(a, places, &DecimalCoeff::I128(b), 0),
        (Number::Decimal(a, one), Number::Decimal(b, other)) => beside_decimal(a, one, b, other),
        (Number::Decimal(a, places), Number::Double(b)) => beside_double(a, places, b),
        (Number::Double(a), Number::Decimal(b, places)) => match beside_double(b, places, a) {
            Some(order) => Some(scalar_order::reversed(order)),
            None => None,
        },
    };
    if step::decided(&decided) {
        #[cfg(verus_keep_ghost)]
        proof! {
            if one_zero(left) && one_zero(right) {
                assert(reverse_order(heights(height(right), height(left))) == heights(height(left), height(right)));
                match (left, right) {
                    (Number::Integer(a), Number::Decimal(_, _)) => {
                        assert(decimal_height(a as int, 0) == height(left));
                    }
                    (Number::Decimal(_, _), Number::Integer(b)) => {
                        assert(decimal_height(b as int, 0) == height(right));
                    }
                    _ => {}
                }
            }
        }
        return decided;
    }
    let (one, one_places) = written(left, write);
    let (other, other_places) = written(right, write);
    #[cfg(verus_keep_ghost)]
    proof! {
        let (a, b) = (decimal_height(text_value(one@), one_places as int), decimal_height(text_value(other@), other_places as int));
        decimals_go_by_height(text_value(one@), one_places as int, text_value(other@), other_places as int);
        scale_positive(1074);
        if one_places >= 0 { ten_to_positive(one_places as nat); }
        if other_places >= 0 { ten_to_positive(other_places as nat); }
        if let Number::Decimal(_, places) = left { if places >= 0 { ten_to_positive(places as nat); } }
        if let Number::Decimal(_, places) = right { if places >= 0 { ten_to_positive(places as nat); } }
        level_heights_stand_alike(a, height(left), b);
        level_heights_stand_alike(b, height(right), height(left));
    }
    decimal_order::numerals(one.as_slice(), one_places, other.as_slice(), other_places)
}

#[cfg(test)]
#[test]
fn binary_products_change_radix_at_the_integral_boundary() {
    assert_eq!(step::product(1, 0), (false, true, 1074));
    assert_eq!(step::product((-0.5f64).to_bits(), 1073), (true, true, 1));
    assert_eq!(step::product(1f64.to_bits(), 1074), (false, false, 0));
    assert_eq!(step::product(2f64.to_bits(), 1075), (false, false, 1));
}
