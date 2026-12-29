//! The exact order of two decimals, at every coefficient size.
//!
//! A decimal is `coefficient * 10^-scale`. Two decimals order as their coefficients do once both are written at the
//! larger scale (`decimal_order`), so `1.0` and `1.00` are the same value. [`decimals`] decides it within `i128`: the
//! signs first (a positive power of ten keeps a sign), then the coefficients, multiplying the one at the smaller scale
//! by ten once per scale step and answering `None` when that leaves `i128`. [`exact`] always answers, for the scales of
//! a stored decimal: a coefficient above a tenth of the other one passes it with the next place. [`numerals`] decides the same order for
//! coefficients of any size written as numerals (`order/number.rs` passes a big integer's radix-10 text): the signs, then the
//! places of the leading digits (`digits - scale`), then the digits padded with zeros to one length, read
//! lexicographically. Rescaling a coefficient is padding its digits (`padded_value`), and digit strings of one length
//! order by value as they order lexicographically (`digit_order_value`), so no power of ten is built. Verus area
//! `decimal_order` proves the three against `decimal_order`, and link area `decimal_order` proves the spec equal to Lean
//! `RTDB.Query.Relational.decimalOrder` (and `text_value` equal to `numeralText`), where `decimalOrder_rescale` shows
//! trailing zeros never move a decimal, `decimalOrder_value` that the order is the value order, and
//! `coefficients_misorder` that the unscaled coefficients would misorder. The one trusted fact is that `num-bigint`'s
//! radix-10 text of a big integer is a numeral writing it.

#![allow(unexpected_cfgs)]

use crate::scalar_order;
use crate::truth::Order;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `10^exponent`.
// lean-link: decimal_order
pub open spec fn ten_to(exponent: nat) -> int
    decreases exponent,
{
    if exponent == 0 { 1 } else { 10 * ten_to((exponent - 1) as nat) }
}

/// The order of two integers by value.
// lean-link: decimal_order
pub open spec fn by_value(left: int, right: int) -> Order {
    if left < right {
        Order::Less
    } else if right < left {
        Order::Greater
    } else {
        Order::Equal
    }
}

/// The order of `left * 10^-left_scale` and `right * 10^-right_scale`: the coefficients at the larger scale. Lean
/// `RTDB.Query.Relational.decimalOrder` (link area `decimal_order`).
// lean-link: decimal_order = RTDB.Query.Relational.decimalOrder
pub open spec fn decimal_order(left: int, left_scale: int, right: int, right_scale: int) -> Order {
    if right_scale <= left_scale {
        by_value(left, right * ten_to((left_scale - right_scale) as nat))
    } else {
        by_value(left * ten_to((right_scale - left_scale) as nat), right)
    }
}

/// The coefficient ends in no zero that a smaller scale leaves out.
pub open spec fn reduced_form(unscaled: int, scale: int) -> bool { scale == 0 || unscaled % 10 != 0 }

/// A power of ten is positive.
pub proof fn ten_to_positive(exponent: nat)
    ensures ten_to(exponent) >= 1,
    decreases exponent,
{
    reveal(ten_to);
    if exponent > 0 {
        ten_to_positive((exponent - 1) as nat);
        assert(ten_to(exponent) == 10 * ten_to((exponent - 1) as nat));
    } else {
        assert(ten_to(exponent) == 1);
    }
}

/// A positive factor keeps a sign.
pub proof fn sign_kept(value: int, factor: int)
    requires factor >= 1,
    ensures
        value > 0 ==> value * factor > 0,
        value < 0 ==> value * factor < 0,
        value == 0 ==> value * factor == 0,
{
    assert(value > 0 ==> value * factor > 0) by (nonlinear_arith) requires factor >= 1;
    assert(value < 0 ==> value * factor < 0) by (nonlinear_arith) requires factor >= 1;
}

/// Every byte is an ASCII digit.
pub open spec fn all_digits(digits: Seq<u8>) -> bool {
    forall|i: int| 0 <= i < digits.len() ==> 48 <= #[trigger] digits[i] && digits[i] <= 57
}

/// The value of ASCII decimal digits, most significant first. Lean `RTDB.Query.Relational.numeralValue` (link area
/// `decimal_order`).
#[verifier::opaque]
// lean-link: decimal_order = RTDB.Query.Relational.numeralValue
pub open spec fn numeral_value(digits: Seq<u8>) -> int
    decreases digits.len(),
{
    if digits.len() == 0 {
        0
    } else {
        (digits[0] as int - 48) * ten_to((digits.len() - 1) as nat) + numeral_value(digits.drop_first())
    }
}

/// The digits of a numeral: what follows an optional minus sign.
pub open spec fn numeral_body(text: Seq<u8>) -> Seq<u8> {
    if text.len() > 0 && text[0] == 45u8 { text.drop_first() } else { text }
}

/// A numeral: an optional minus sign, then at least one ASCII digit.
pub open spec fn numeral(text: Seq<u8>) -> bool {
    numeral_body(text).len() > 0 && all_digits(numeral_body(text))
}

/// The integer a numeral writes. Lean `RTDB.Query.Relational.numeralText` (link area `decimal_order`).
// lean-link: decimal_order = RTDB.Query.Relational.numeralText
pub open spec fn text_value(text: Seq<u8>) -> int {
    if text.len() > 0 && text[0] == 45u8 { -numeral_value(text.drop_first()) } else { numeral_value(text) }
}

/// `count` zero digits.
pub open spec fn zeros(count: nat) -> Seq<u8> {
    Seq::new(count, |_i: int| 48u8)
}

/// `digits` followed by zero digits up to `length`.
pub open spec fn padded(digits: Seq<u8>, length: nat) -> Seq<u8> {
    digits + zeros((length - digits.len()) as nat)
}

/// The lexicographic order of two digit strings, read from the most significant digit.
#[verifier::opaque]
pub open spec fn digit_order(left: Seq<u8>, right: Seq<u8>) -> Order
    decreases left.len(),
{
    if left.len() == 0 || right.len() == 0 {
        Order::Equal
    } else if left[0] < right[0] {
        Order::Less
    } else if right[0] < left[0] {
        Order::Greater
    } else {
        digit_order(left.drop_first(), right.drop_first())
    }
}

/// Powers of ten multiply by adding exponents.
pub proof fn ten_to_add(a: nat, b: nat)
    ensures ten_to(a + b) == ten_to(a) * ten_to(b),
    decreases a,
{
    reveal(ten_to);
    if a == 0 {
        assert(ten_to(0) == 1);
    } else {
        let p = (a - 1) as nat;
        ten_to_add(p, b);
        assert(ten_to(a + b) == 10 * ten_to(p + b));
        assert(ten_to(a) == 10 * ten_to(p));
        assert(10 * (ten_to(p) * ten_to(b)) == (10 * ten_to(p)) * ten_to(b)) by (nonlinear_arith);
    }
}

/// Powers of ten grow with their exponent.
pub proof fn ten_to_monotone(a: nat, b: nat)
    requires a <= b,
    ensures ten_to(a) <= ten_to(b),
{
    let d = (b - a) as nat;
    ten_to_add(a, d);
    ten_to_positive(a);
    ten_to_positive(d);
    assert(a + d == b);
    assert(ten_to(a) <= ten_to(a) * ten_to(d)) by (nonlinear_arith) requires ten_to(a) >= 1, ten_to(d) >= 1;
}

/// The tail of a digit string is a digit string.
pub proof fn all_digits_rest(digits: Seq<u8>)
    requires all_digits(digits), digits.len() > 0,
    ensures all_digits(digits.drop_first()),
{
    let rest = digits.drop_first();
    assert forall|i: int| 0 <= i < rest.len() implies 48 <= #[trigger] rest[i] && rest[i] <= 57 by {
        assert(rest[i] == digits[i + 1]);
    }
}

/// `n` digits write a value below `10^n`, and at least `10^(n-1)` when the first digit is not zero.
pub proof fn numeral_bounds(digits: Seq<u8>)
    requires all_digits(digits),
    ensures
        0 <= numeral_value(digits) < ten_to(digits.len()),
        digits.len() == 0 ==> numeral_value(digits) == 0,
        digits.len() > 0 && digits[0] != 48u8 ==> ten_to((digits.len() - 1) as nat) <= numeral_value(digits),
    decreases digits.len(),
{
    reveal(numeral_value);
    if digits.len() == 0 {
        assert(ten_to(0) == 1);
    } else {
        let rest = digits.drop_first();
        all_digits_rest(digits);
        numeral_bounds(rest);
        assert(48 <= digits[0] && digits[0] <= 57);
        let t = ten_to(rest.len());
        let d = digits[0] as int - 48;
        let r = numeral_value(rest);
        ten_to_positive(rest.len());
        assert(rest.len() == (digits.len() - 1) as nat);
        assert(ten_to(digits.len()) == 10 * t);
        assert(numeral_value(digits) == d * t + r);
        assert(0 <= d * t + r && d * t + r < 10 * t) by (nonlinear_arith)
            requires 0 <= d <= 9, 0 <= r < t, t >= 1;
        if digits[0] != 48u8 {
            assert(t <= d * t + r) by (nonlinear_arith) requires 1 <= d, 0 <= r, t >= 1;
        }
    }
}

/// Zero digits write zero.
pub proof fn zeros_value(count: nat)
    ensures numeral_value(zeros(count)) == 0,
    decreases count,
{
    reveal(numeral_value);
    if count > 0 {
        let z = zeros(count);
        assert(z.drop_first() =~= zeros((count - 1) as nat));
        zeros_value((count - 1) as nat);
        assert(z[0] == 48u8);
        assert(numeral_value(z) == (z[0] as int - 48) * ten_to((z.len() - 1) as nat) + numeral_value(z.drop_first()));
    }
}

/// Appending `count` zero digits multiplies the value by `10^count`: rescaling a coefficient is padding its digits.
pub proof fn padded_value(digits: Seq<u8>, count: nat)
    ensures numeral_value(digits + zeros(count)) == numeral_value(digits) * ten_to(count),
    decreases digits.len(),
{
    reveal(numeral_value);
    let z = zeros(count);
    if digits.len() == 0 {
        assert(digits + z =~= z);
        zeros_value(count);
    } else {
        let rest = digits.drop_first();
        let whole = digits + z;
        assert(whole.drop_first() =~= rest + z);
        assert(whole[0] == digits[0]);
        padded_value(rest, count);
        ten_to_add(rest.len(), count);
        let d = digits[0] as int - 48;
        let t = ten_to(rest.len());
        let k = ten_to(count);
        let r = numeral_value(rest);
        assert((whole.len() - 1) as nat == rest.len() + count);
        assert(numeral_value(whole) == d * ten_to(rest.len() + count) + numeral_value(rest + z));
        assert(d * (t * k) + r * k == (d * t + r) * k) by (nonlinear_arith);
    }
}

/// Padding a digit string keeps it a digit string.
pub proof fn padded_digits(digits: Seq<u8>, length: nat)
    requires all_digits(digits), digits.len() <= length,
    ensures all_digits(padded(digits, length)), padded(digits, length).len() == length,
{
    let p = padded(digits, length);
    assert forall|i: int| 0 <= i < p.len() implies 48 <= #[trigger] p[i] && p[i] <= 57 by {
        if i < digits.len() {
            assert(p[i] == digits[i]);
        } else {
            assert(p[i] == 48u8);
        }
    }
}

/// Two digit strings of one length order by value as they order lexicographically.
pub proof fn digit_order_value(left: Seq<u8>, right: Seq<u8>)
    requires all_digits(left), all_digits(right), left.len() == right.len(),
    ensures by_value(numeral_value(left), numeral_value(right)) == digit_order(left, right),
    decreases left.len(),
{
    reveal(digit_order);
    reveal(numeral_value);
    if left.len() > 0 {
        let lr = left.drop_first();
        let rr = right.drop_first();
        all_digits_rest(left);
        all_digits_rest(right);
        digit_order_value(lr, rr);
        numeral_bounds(lr);
        numeral_bounds(rr);
        assert(48 <= left[0] && left[0] <= 57);
        assert(48 <= right[0] && right[0] <= 57);
        let t = ten_to(lr.len());
        ten_to_positive(lr.len());
        let a = left[0] as int - 48;
        let b = right[0] as int - 48;
        let x = numeral_value(lr);
        let y = numeral_value(rr);
        assert(lr.len() == (left.len() - 1) as nat);
        assert(numeral_value(left) == a * t + x);
        assert(numeral_value(right) == b * t + y);
        if left[0] < right[0] {
            assert(a * t + x < b * t + y) by (nonlinear_arith) requires a < b, 0 <= x < t, 0 <= y, t >= 1;
        } else if right[0] < left[0] {
            assert(b * t + y < a * t + x) by (nonlinear_arith) requires b < a, 0 <= y < t, 0 <= x, t >= 1;
        } else {
            assert(a * t == b * t) by (nonlinear_arith) requires a == b;
        }
    }
}

/// Two decimals whose leading digits sit at different places (`digits - scale`) order by those places.
pub proof fn places_separate(left: Seq<u8>, left_scale: int, right: Seq<u8>, right_scale: int)
    requires
        all_digits(left),
        all_digits(right),
        left.len() > 0,
        right.len() > 0,
        left[0] != 48u8,
        right[0] != 48u8,
        left.len() - left_scale != right.len() - right_scale,
    ensures
        decimal_order(numeral_value(left), left_scale, numeral_value(right), right_scale)
            == by_value(left.len() - left_scale, right.len() - right_scale),
{
    numeral_bounds(left);
    numeral_bounds(right);
    let vl = numeral_value(left);
    let vr = numeral_value(right);
    let nl = left.len() as int;
    let nr = right.len() as int;
    if right_scale <= left_scale {
        let k = (left_scale - right_scale) as nat;
        let p = ten_to(k);
        ten_to_positive(k);
        if nl - left_scale < nr - right_scale {
            ten_to_monotone(nl as nat, ((nr - 1) as nat + k) as nat);
            ten_to_add((nr - 1) as nat, k);
            let low = ten_to((nr - 1) as nat);
            assert(low * p <= vr * p) by (nonlinear_arith) requires low <= vr, p >= 1;
        } else {
            ten_to_monotone((nr as nat + k) as nat, (nl - 1) as nat);
            ten_to_add(nr as nat, k);
            let high = ten_to(nr as nat);
            assert(vr * p < high * p) by (nonlinear_arith) requires vr < high, p >= 1;
        }
    } else {
        let k = (right_scale - left_scale) as nat;
        let p = ten_to(k);
        ten_to_positive(k);
        if nl - left_scale < nr - right_scale {
            ten_to_monotone((nl as nat + k) as nat, (nr - 1) as nat);
            ten_to_add(nl as nat, k);
            let high = ten_to(nl as nat);
            assert(vl * p < high * p) by (nonlinear_arith) requires vl < high, p >= 1;
        } else {
            ten_to_monotone(nr as nat, ((nl - 1) as nat + k) as nat);
            ten_to_add((nl - 1) as nat, k);
            let low = ten_to((nl - 1) as nat);
            assert(low * p <= vl * p) by (nonlinear_arith) requires low <= vl, p >= 1;
        }
    }
}

/// Two decimals whose leading digits sit at one place order as their digit strings padded to one length.
pub proof fn places_tie(left: Seq<u8>, left_scale: int, right: Seq<u8>, right_scale: int, length: nat)
    requires
        all_digits(left),
        all_digits(right),
        left.len() - left_scale == right.len() - right_scale,
        length == if left.len() < right.len() { right.len() } else { left.len() },
    ensures
        decimal_order(numeral_value(left), left_scale, numeral_value(right), right_scale)
            == digit_order(padded(left, length), padded(right, length)),
{
    let lk = (length - left.len()) as nat;
    let rk = (length - right.len()) as nat;
    padded_value(left, lk);
    padded_value(right, rk);
    padded_digits(left, length);
    padded_digits(right, length);
    digit_order_value(padded(left, length), padded(right, length));
    assert(ten_to(0) == 1);
    if right_scale <= left_scale {
        assert(lk == 0);
        assert(rk == (left_scale - right_scale) as nat);
    } else {
        assert(rk == 0);
        assert(lk == (right_scale - left_scale) as nat);
    }
}

/// Negating both values reverses their order.
pub proof fn decimal_order_negated(left: int, left_scale: int, right: int, right_scale: int)
    ensures
        decimal_order(-left, left_scale, -right, right_scale)
            == scalar_order::reverse_order(decimal_order(left, left_scale, right, right_scale)),
{
    let up = ten_to((left_scale - right_scale) as nat);
    let down = ten_to((right_scale - left_scale) as nat);
    assert((-right) * up == -(right * up)) by (nonlinear_arith);
    assert((-left) * down == -(left * down)) by (nonlinear_arith);
}

}

/// The order of `left * 10^-left_scale` and `right * 10^-right_scale`, or `None` when the coefficient at the smaller
/// scale leaves `i128` at the larger one (never at equal scales).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        match out {
            Some(order) => order == decimal_order(left as int, left_scale as int, right as int, right_scale as int),
            None => left_scale != right_scale,
        },
))]
pub fn decimals(left: i128, left_scale: i32, right: i128, right_scale: i32) -> Option<Order> {
    let left_sign: i128 = if left < 0 { -1 } else if left > 0 { 1 } else { 0 };
    let right_sign: i128 = if right < 0 { -1 } else if right > 0 { 1 } else { 0 };
    #[cfg(verus_keep_ghost)]
    proof! {
        let up = ten_to((left_scale - right_scale) as nat);
        let down = ten_to((right_scale - left_scale) as nat);
        ten_to_positive((left_scale - right_scale) as nat);
        ten_to_positive((right_scale - left_scale) as nat);
        sign_kept(right as int, up);
        sign_kept(left as int, down);
    }
    if left_sign != right_sign || left_sign == 0 {
        return Some(scalar_order::integers(left_sign, right_sign));
    }
    let wider = right_scale <= left_scale;
    let distance: u64 = if wider {
        (left_scale as i64 - right_scale as i64) as u64
    } else {
        (right_scale as i64 - left_scale as i64) as u64
    };
    let mut scaled: i128 = if wider { right } else { left };
    let mut step: u64 = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            step <= distance,
            distance as int == if wider { left_scale - right_scale } else { right_scale - left_scale },
            scaled as int == (if wider { right as int } else { left as int }) * ten_to(step as nat),
        decreases distance - step,
    ))]
    while step < distance {
        if scaled > 17014118346046923173168730371588410572 || scaled < -17014118346046923173168730371588410572 {
            return None;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            let base: int = if wider { right as int } else { left as int };
            assert(ten_to((step + 1) as nat) == 10 * ten_to(step as nat));
            assert(base * ten_to((step + 1) as nat) == (base * ten_to(step as nat)) * 10) by (nonlinear_arith)
                requires ten_to((step + 1) as nat) == 10 * ten_to(step as nat);
        }
        scaled = scaled * 10;
        step += 1;
    }
    Some(if wider { scalar_order::integers(left, scaled) } else { scalar_order::integers(scaled, right) })
}

/// The distance of an integer from zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int == if value < 0 { -(value as int) } else { value as int },
))]
fn magnitude(value: i128) -> u128 {
    if value < 0 { (-(value + 1)) as u128 + 1 } else { value as u128 }
}

/// The order of `whole` and `part * 10^places`. A part above a tenth of `whole` passes it with the next place, so
/// nothing leaves `u128`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires part >= 1,
    ensures out == by_value(whole as int, part as int * ten_to(places as nat)),
))]
fn beside_places(whole: u128, part: u128, places: u8) -> Order {
    let mut held = part;
    let mut rest = places;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            held >= 1,
            held as int * ten_to(rest as nat) == part as int * ten_to(places as nat),
        decreases rest,
    ))]
    while rest > 0 {
        #[cfg(verus_keep_ghost)]
        proof! {
            let next = ten_to((rest - 1) as nat);
            ten_to_positive((rest - 1) as nat);
            assert(ten_to(rest as nat) == 10 * next);
            assert(held as int * (10 * next) == (held as int * 10) * next) by (nonlinear_arith);
            assert((held as int * 10) * next >= held as int * 10) by (nonlinear_arith) requires next >= 1, held as int >= 1;
        }
        if held > whole / 10 {
            return Order::Less;
        }
        held = held * 10;
        rest = rest - 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(ten_to(0) == 1); }
    if whole < held {
        Order::Less
    } else if held < whole {
        Order::Greater
    } else {
        Order::Equal
    }
}

/// The order of two decimals whose coefficients fit `i128`, at any two scales of a stored decimal. It always answers.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == decimal_order(left as int, left_scale as int, right as int, right_scale as int),
))]
pub fn exact(left: i128, left_scale: u8, right: i128, right_scale: u8) -> Order {
    #[cfg(verus_keep_ghost)]
    proof! {
        let up = ten_to((left_scale - right_scale) as nat);
        let down = ten_to((right_scale - left_scale) as nat);
        ten_to_positive((left_scale - right_scale) as nat);
        ten_to_positive((right_scale - left_scale) as nat);
        sign_kept(right as int, up);
        sign_kept(left as int, down);
    }
    // A power of ten keeps a sign, and two numbers of different signs order as their coefficients do.
    if left == 0 || right == 0 || (left < 0) != (right < 0) {
        return scalar_order::integers(left, right);
    }
    let (whole, part) = (magnitude(left), magnitude(right));
    let order = if right_scale <= left_scale {
        beside_places(whole, part, left_scale - right_scale)
    } else {
        scalar_order::reversed(beside_places(part, whole, right_scale - left_scale))
    };
    #[cfg(verus_keep_ghost)]
    proof! { decimal_order_negated(whole as int, left_scale as int, part as int, right_scale as int); }
    if left < 0 { scalar_order::reversed(order) } else { order }
}

/// The coefficient and scale that write a decimal with no trailing zero. Decimals of one value have one such form.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.1 <= scale,
        reduced_form(out.0 as int, out.1 as int),
        decimal_order(unscaled as int, scale as int, out.0 as int, out.1 as int) == Order::Equal,
))]
pub fn reduced(unscaled: i128, scale: u8) -> (i128, u8) {
    // Its magnitude leaves `i128`, and it ends in no zero.
    if unscaled == i128::MIN {
        #[cfg(verus_keep_ghost)]
        proof! { assert(unscaled as int * ten_to(0) == unscaled as int) by { assert(ten_to(0) == 1); } }
        return (unscaled, scale);
    }
    let negative = unscaled < 0;
    let magnitude: u128 = if negative { (-unscaled) as u128 } else { unscaled as u128 };
    let mut rest: u128 = magnitude;
    let mut left: u8 = scale;
    #[cfg(verus_keep_ghost)]
    proof! { assert(ten_to(0) == 1); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            left <= scale,
            rest <= magnitude,
            magnitude <= i128::MAX,
            magnitude as int == rest as int * ten_to((scale - left) as nat),
        decreases left,
    ))]
    while left > 0 && rest % 10 == 0 {
        #[cfg(verus_keep_ghost)]
        proof! {
            let power = ten_to((scale - left) as nat);
            let tenth = (rest / 10) as int;
            assert(ten_to((scale - left + 1) as nat) == 10 * power);
            assert(rest as int == 10 * tenth);
            assert(tenth * (10 * power) == (10 * tenth) * power) by (nonlinear_arith);
        }
        rest = rest / 10;
        left = left - 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        let power = ten_to((scale - left) as nat);
        assert((-(rest as int)) * power == -(rest as int * power)) by (nonlinear_arith);
    }
    (if negative { -(rest as i128) } else { rest as i128 }, left)
}

/// Reads a numeral: whether it is negative and where its significant digits start (after the sign and any leading
/// zeros, so at the end for zero), or `None` when `text` is not a numeral.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        match out {
            Some((negative, first)) => {
                &&& numeral(text@)
                &&& first <= text.len()
                &&& first < text.len() ==> text@[first as int] != 48u8
                &&& all_digits(text@.subrange(first as int, text.len() as int))
                &&& text_value(text@) == if negative {
                    -numeral_value(text@.subrange(first as int, text.len() as int))
                } else {
                    numeral_value(text@.subrange(first as int, text.len() as int))
                }
            },
            None => !numeral(text@),
        },
))]
fn read_numeral(text: &[u8]) -> Option<(bool, usize)> {
    let negative = text.len() > 0 && text[0] == 45;
    let start: usize = if negative { 1 } else { 0 };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(numeral_body(text@) =~= text@.subrange(start as int, text.len() as int));
    }
    if start == text.len() {
        return None;
    }
    let mut at = start;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            start <= at <= text.len(),
            numeral_body(text@) =~= text@.subrange(start as int, text.len() as int),
            forall|j: int| start <= j < at ==> 48 <= #[trigger] text@[j] && text@[j] <= 57,
        decreases text.len() - at,
    ))]
    while at < text.len() {
        if text[at] < 48 || text[at] > 57 {
            #[cfg(verus_keep_ghost)]
            proof! {
                let body = numeral_body(text@);
                assert(body[(at - start) as int] == text@[at as int]);
            }
            return None;
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        let body = numeral_body(text@);
        assert forall|i: int| 0 <= i < body.len() implies 48 <= #[trigger] body[i] && body[i] <= 57 by {
            assert(body[i] == text@[start + i]);
        }
    }
    let mut first = start;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            start <= first <= text.len(),
            numeral(text@),
            forall|j: int| start <= j < text.len() ==> 48 <= #[trigger] text@[j] && text@[j] <= 57,
            numeral_value(text@.subrange(start as int, text.len() as int))
                == numeral_value(text@.subrange(first as int, text.len() as int)),
        decreases text.len() - first,
    ))]
    while first < text.len() && text[first] == 48 {
        #[cfg(verus_keep_ghost)]
        proof! {
            reveal(numeral_value);
            let digits = text@.subrange(first as int, text.len() as int);
            assert(digits[0] == 48u8);
            assert(digits.drop_first() =~= text@.subrange(first + 1, text.len() as int));
            assert(numeral_value(digits)
                == (digits[0] as int - 48) * ten_to((digits.len() - 1) as nat) + numeral_value(digits.drop_first()));
        }
        first += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        let digits = text@.subrange(first as int, text.len() as int);
        assert forall|i: int| 0 <= i < digits.len() implies 48 <= #[trigger] digits[i] && digits[i] <= 57 by {
            assert(digits[i] == text@[first + i]);
        }
        if negative {
            assert(text@.drop_first() =~= text@.subrange(1, text.len() as int));
        } else {
            assert(text@ =~= text@.subrange(0, text.len() as int));
        }
    }
    Some((negative, first))
}

/// The order of two nonzero magnitudes `left[left_first..] * 10^-left_scale` and `right[right_first..] *
/// 10^-right_scale`, each written without leading zeros: the places of their leading digits, then their digits padded
/// with zeros to one length. No power of ten is ever built.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        left_first < left.len(),
        right_first < right.len(),
        left@[left_first as int] != 48u8,
        right@[right_first as int] != 48u8,
        all_digits(left@.subrange(left_first as int, left.len() as int)),
        all_digits(right@.subrange(right_first as int, right.len() as int)),
    ensures
        out == decimal_order(
            numeral_value(left@.subrange(left_first as int, left.len() as int)),
            left_scale as int,
            numeral_value(right@.subrange(right_first as int, right.len() as int)),
            right_scale as int,
        ),
))]
fn magnitudes(left: &[u8], left_first: usize, left_scale: i64, right: &[u8], right_first: usize, right_scale: i64) -> Order {
    let left_length = left.len() - left_first;
    let right_length = right.len() - right_first;
    let left_place = left_length as i128 - left_scale as i128;
    let right_place = right_length as i128 - right_scale as i128;
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost x = left@.subrange(left_first as int, left.len() as int);
        let ghost y = right@.subrange(right_first as int, right.len() as int);
    }
    if left_place != right_place {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(x[0] == left@[left_first as int]);
            assert(y[0] == right@[right_first as int]);
            places_separate(x, left_scale as int, y, right_scale as int);
        }
        return scalar_order::integers(left_place, right_place);
    }
    let length = if left_length < right_length { right_length } else { left_length };
    #[cfg(verus_keep_ghost)]
    proof! {
        places_tie(x, left_scale as int, y, right_scale as int, length as nat);
        assert(padded(x, length as nat).subrange(0, length as int) =~= padded(x, length as nat));
        assert(padded(y, length as nat).subrange(0, length as int) =~= padded(y, length as nat));
    }
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= length,
            left_first <= left@.len(),
            right_first <= right@.len(),
            left_first + left_length == left@.len(),
            right_first + right_length == right@.len(),
            left_length == x.len(),
            right_length == y.len(),
            x == left@.subrange(left_first as int, left.len() as int),
            y == right@.subrange(right_first as int, right.len() as int),
            length == if left_length < right_length { right_length } else { left_length },
            padded(x, length as nat).len() == length,
            padded(y, length as nat).len() == length,
            decimal_order(numeral_value(x), left_scale as int, numeral_value(y), right_scale as int)
                == digit_order(
                    padded(x, length as nat).subrange(at as int, length as int),
                    padded(y, length as nat).subrange(at as int, length as int),
                ),
        decreases length - at,
    ))]
    while at < length {
        let l: u8 = if at < left_length { left[left_first + at] } else { 48 };
        let r: u8 = if at < right_length { right[right_first + at] } else { 48 };
        #[cfg(verus_keep_ghost)]
        proof! {
            reveal(digit_order);
            let px = padded(x, length as nat);
            let py = padded(y, length as nat);
            let lt = px.subrange(at as int, length as int);
            let rt = py.subrange(at as int, length as int);
            assert(lt[0] == px[at as int]);
            assert(rt[0] == py[at as int]);
            if at < left_length {
                assert(px[at as int] == x[at as int]);
                assert(x[at as int] == left@[left_first + at]);
            } else {
                assert(px[at as int] == zeros((length - left_length) as nat)[at - left_length]);
            }
            if at < right_length {
                assert(py[at as int] == y[at as int]);
                assert(y[at as int] == right@[right_first + at]);
            } else {
                assert(py[at as int] == zeros((length - right_length) as nat)[at - right_length]);
            }
            assert(lt.drop_first() =~= px.subrange(at + 1, length as int));
            assert(rt.drop_first() =~= py.subrange(at + 1, length as int));
        }
        if l != r {
            return scalar_order::integers(l as i128, r as i128);
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { reveal(digit_order); }
    Order::Equal
}

/// The order of the decimals `left * 10^-left_scale` and `right * 10^-right_scale` whose coefficients are written as
/// numerals (an optional minus sign, then ASCII digits), at any size, or `None` when either text is not a numeral. The
/// signs decide first, then the magnitudes (`magnitudes`), seen from the other side when both are negative. This is
/// the big-integer path of `order/number.rs`, so both paths decide `decimal_order`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        match out {
            Some(order) => {
                &&& numeral(left@)
                &&& numeral(right@)
                &&& order == decimal_order(text_value(left@), left_scale as int, text_value(right@), right_scale as int)
            },
            None => !numeral(left@) || !numeral(right@),
        },
))]
pub fn numerals(left: &[u8], left_scale: i64, right: &[u8], right_scale: i64) -> Option<Order> {
    let (left_negative, left_first) = match read_numeral(left) {
        Some(read) => read,
        None => return None,
    };
    let (right_negative, right_first) = match read_numeral(right) {
        Some(read) => read,
        None => return None,
    };
    let left_sign: i128 = if left_first == left.len() { 0 } else if left_negative { -1 } else { 1 };
    let right_sign: i128 = if right_first == right.len() { 0 } else if right_negative { -1 } else { 1 };
    #[cfg(verus_keep_ghost)]
    proof! {
        let x = left@.subrange(left_first as int, left.len() as int);
        let y = right@.subrange(right_first as int, right.len() as int);
        numeral_bounds(x);
        numeral_bounds(y);
        if left_first < left.len() {
            assert(x[0] == left@[left_first as int]);
            ten_to_positive((x.len() - 1) as nat);
        }
        if right_first < right.len() {
            assert(y[0] == right@[right_first as int]);
            ten_to_positive((y.len() - 1) as nat);
        }
        let up = ten_to((left_scale - right_scale) as nat);
        let down = ten_to((right_scale - left_scale) as nat);
        ten_to_positive((left_scale - right_scale) as nat);
        ten_to_positive((right_scale - left_scale) as nat);
        sign_kept(text_value(right@), up);
        sign_kept(text_value(left@), down);
    }
    if left_sign != right_sign || left_sign == 0 {
        return Some(scalar_order::integers(left_sign, right_sign));
    }
    let magnitude = magnitudes(left, left_first, left_scale, right, right_first, right_scale);
    #[cfg(verus_keep_ghost)]
    proof! {
        decimal_order_negated(
            numeral_value(left@.subrange(left_first as int, left.len() as int)),
            left_scale as int,
            numeral_value(right@.subrange(right_first as int, right.len() as int)),
            right_scale as int,
        );
    }
    Some(if left_negative { scalar_order::reversed(magnitude) } else { magnitude })
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::{decimals, exact, numerals, reduced};
    use crate::truth::Order;

    #[test]
    fn decimals_order_by_value_at_the_larger_scale() {
        assert!(matches!(decimals(10, 1, 2, 0), Some(Order::Less)));
        assert!(matches!(decimals(100, 2, 1, 0), Some(Order::Equal)));
        assert!(matches!(decimals(-5, 0, 3, 7), Some(Order::Less)));
        assert!(matches!(decimals(0, 3, 0, -2), Some(Order::Equal)));
        assert!(matches!(decimals(1, 40, 1, 0), None));
        assert!(matches!(decimals(1, 0, 15, 1), Some(Order::Less)));
        assert!(matches!(decimals(i128::MAX, 0, 1, 1), None));
    }

    #[test]
    fn stored_decimals_always_order() {
        assert!(matches!(exact(100, 2, 1, 0), Order::Equal));
        assert!(matches!(exact(-5, 0, -4, 7), Order::Less));
        assert!(matches!(exact(1, 255, 1, 0), Order::Less));
        assert!(matches!(exact(i128::MAX, 0, 1, 1), Order::Greater));
        assert!(matches!(exact(i128::MIN, 0, i128::MIN, 1), Order::Less));
        assert!(matches!(exact(i128::MIN, 38, i128::MAX, 0), Order::Less));
        assert!(matches!(exact(17, 1, 1, 0), Order::Greater));
    }

    #[test]
    fn decimals_of_one_value_reduce_to_one_form() {
        assert_eq!(reduced(150, 2), (15, 1));
        assert_eq!(reduced(-1500, 3), (-15, 1));
        assert_eq!(reduced(500, 2), (5, 0));
        assert_eq!(reduced(500, 0), (500, 0));
        assert_eq!(reduced(0, 38), (0, 0));
        assert_eq!(reduced(i128::MIN, 2), (i128::MIN, 2));
    }

    #[test]
    fn numerals_order_by_value_at_any_size() {
        assert!(matches!(numerals(b"10", 1, b"2", 0), Some(Order::Less)));
        assert!(matches!(numerals(b"100", 2, b"1", 0), Some(Order::Equal)));
        assert!(matches!(numerals(b"-5", 0, b"3", 7), Some(Order::Less)));
        assert!(matches!(numerals(b"0", 3, b"-0", -2), Some(Order::Equal)));
        assert!(matches!(numerals(b"9", 0, b"10", 0), Some(Order::Less)));
        assert!(matches!(numerals(b"-9", 0, b"-10", 0), Some(Order::Greater)));
        assert!(matches!(numerals(b"0012", 1, b"12", 1), Some(Order::Equal)));
        assert!(matches!(numerals(b"1", 40, b"1", 0), Some(Order::Less)));
        let big = "1".repeat(80);
        let bigger = format!("{big}1");
        assert!(matches!(numerals(big.as_bytes(), 0, bigger.as_bytes(), 1), Some(Order::Less)));
        assert!(matches!(numerals(bigger.as_bytes(), 1, big.as_bytes(), 0), Some(Order::Greater)));
        assert!(matches!(numerals(b"", 0, b"1", 0), None));
        assert!(matches!(numerals(b"-", 0, b"1", 0), None));
        assert!(matches!(numerals(b"1x", 0, b"1", 0), None));
    }
}
