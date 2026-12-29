//! `+ - * / %` over two decimals, from their coefficients to the coefficient of the type that the table gives.
//!
//! A sum, a product and what `%` leaves are exact. A quotient is the nearest number of its last place, a half away from
//! zero. A result that the type does not hold is refused and never cut. The steps between are exact in 640 bits; a step
//! that needs more is refused too, and its result is far longer than a decimal.
//!
//! Whoever divides is not under contract. It gets the two numbers from [`quotient_parts`] or [`remainder_parts`] and hands
//! back quotient and rest, and a pair that is not what the division gives is refused as such, so it never becomes a value.
//! `verification/verus/decimal_row` mounts this file.

#![allow(unexpected_cfgs)]

use crate::decimal_shape::DecimalShape;
use crate::wide::{Wide, at_least, difference, divides, of, product, raised, sum, times_plus};

#[cfg(verus_keep_ghost)]
use crate::wide::{is_division, places_rise, room, split, up, value, zeros_above};
#[cfg(verus_keep_ghost)]
use crate::{limbs::{base, low, low_is_below_its_place, low_reads_its_limbs, place}, tens::{tens, tens_rise}};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A decimal: its coefficient in 256 bits of two's complement, the lowest limb first, and its scale.
#[derive(Clone, Copy)]
pub struct Exact {
    pub limbs: [u64; 4],
    pub scale: i32,
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum DecimalFault {
    ByZero,
    Overflow,
    /// The quotient and the rest are not those of the division.
    NoDivision,
}

/// The numbers without a sign that are to be divided.
pub enum Parts {
    Both { dividend: Wide, divisor: Wide },
    LongDividend,
    LongDivisor,
}

/// A number and its sign. Zero has no sign.
pub struct Signed {
    pub negative: bool,
    pub size: Wide,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn size(number: int) -> int { if number < 0 { -number } else { number } }

pub open spec fn signed(negative: bool, size: int) -> int { if negative { -size } else { size } }

/// The number that four limbs spell in two's complement.
pub open spec fn spelled(limbs: Seq<u64>) -> int {
    if 2 * low(limbs, 4) < place(4) { low(limbs, 4) } else { low(limbs, 4) - place(4) }
}

/// The coefficient of the number at `scale`, where that is not the coarser one.
pub open spec fn at(number: Exact, scale: int) -> int { spelled(number.limbs@) * up(scale - number.scale) }

/// Half of the numbers that a type of this width has.
pub open spec fn half(bit_width: u16) -> int {
    if bit_width == 32 { 0x8000_0000 }
    else if bit_width == 64 { 0x8000_0000_0000_0000 * place(0) }
    else if bit_width == 128 { 0x8000_0000_0000_0000 * place(1) }
    else if bit_width == 256 { 0x8000_0000_0000_0000 * place(3) }
    else { 0 }
}

/// The type holds this coefficient: no more digits than its precision, and its width.
pub open spec fn holds(shape: DecimalShape, number: int) -> bool {
    size(number) < up(shape.precision as int) && -half(shape.bit_width) <= number < half(shape.bit_width)
}

/// The coefficient of the exact sum or difference.
pub open spec fn total(left: Exact, right: Exact, subtract: bool, scale: int) -> int {
    if subtract { at(left, scale) - at(right, scale) } else { at(left, scale) + at(right, scale) }
}

/// `out` is a whole number nearest to `dividend / divisor`, and of two such the one away from zero.
pub open spec fn nearest(dividend: int, divisor: int, out: int) -> bool {
    2 * size(out * divisor - dividend) <= size(divisor)
        && (2 * size(out * divisor - dividend) == size(divisor) ==> size(out * divisor) > size(dividend))
}

pub open spec fn times(count: int, number: int) -> int { count * number }

/// `out` is what a quotient cut toward zero leaves: shorter than the divisor, with the sign of the dividend.
pub open spec fn leaves(dividend: int, divisor: int, out: int) -> bool {
    size(out) < size(divisor) && (out == 0 || (out < 0) == (dividend < 0))
        && exists|count: int| #[trigger] times(count, divisor) + out == dividend
}

/// The places by which a quotient at `scale` moves its dividend.
pub open spec fn moved(left: Exact, right: Exact, scale: int) -> int { scale - left.scale + right.scale }

pub open spec fn finer(left: Exact, right: Exact) -> int { if left.scale >= right.scale { left.scale as int } else { right.scale as int } }

impl Signed {
    pub open spec fn number(self) -> int { signed(self.negative, value(self.size)) }
}

/// The highest bit is the sign.
proof fn the_top_bit_tells_the_half(limbs: Seq<u64>)
    requires limbs.len() == 4,
    ensures (limbs[3] >= 0x8000_0000_0000_0000) == (2 * low(limbs, 4) >= place(4)), 0 <= low(limbs, 4) < place(4),
{
    let (limb, unit, top) = (limbs[3] as int, place(3), 0x8000_0000_0000_0000int);
    low_is_below_its_place(limbs, 3);
    low_is_below_its_place(limbs, 4);
    assert(low(limbs, 4) == low(limbs, 3) + limb * unit);
    assert(place(4) == unit * base());
    if limb >= top {
        assert(limb * unit >= top * unit) by (nonlinear_arith) requires limb >= top, unit > 0;
    } else {
        assert(limb * unit <= (top - 1) * unit) by (nonlinear_arith) requires limb <= top - 1, unit > 0;
    }
    assert((top - 1) * unit == top * unit - unit) by (nonlinear_arith);
    assert(2 * (top * unit) == unit * base()) by (nonlinear_arith) requires top == 0x8000_0000_0000_0000int;
}

/// What a type of at most 256 bits holds is far below 640 bits.
proof fn halves_are_short(bit_width: u16)
    ensures 0 <= half(bit_width), 2 * half(bit_width) <= place(4), 1 <= place(4), 2 * place(4) <= room(),
{
    places_rise(0, 1);
    places_rise(1, 3);
    places_rise(0, 3);
    places_rise(3, 4);
    places_rise(4, 10);
    assert(place(1) * base() <= place(4)) by { places_rise(1, 4); }
    assert(place(0) * base() <= place(4)) by { places_rise(0, 4); }
    assert(place(4) * base() >= 2 * place(4)) by (nonlinear_arith) requires place(4) >= 1;
    assert(2 * (0x8000_0000_0000_0000 * place(3)) == place(3) * base()) by (nonlinear_arith);
    assert(2 * (0x8000_0000_0000_0000 * place(1)) == place(1) * base()) by (nonlinear_arith);
    assert(2 * (0x8000_0000_0000_0000 * place(0)) == place(0) * base()) by (nonlinear_arith);
}

pub proof fn a_sign_goes_out(negative: bool, number: int, factor: int)
    ensures signed(negative, number) * factor == signed(negative, number * factor),
{
    assert((-number) * factor == -(number * factor)) by (nonlinear_arith);
}

proof fn up_is_positive(by: int)
    ensures up(by) >= 1,
{
    if by > 0 { tens_rise(0, by as nat); }
}

/// The sign of a quotient, and its product with the divisor.
proof fn signs_meet(left: bool, right: bool, count: int, divisor: int)
    ensures signed(left != right, count) * signed(right, divisor) == signed(left, count * divisor),
{
    assert((-count) * divisor == -(count * divisor)) by (nonlinear_arith);
    assert(count * (-divisor) == -(count * divisor)) by (nonlinear_arith);
    assert((-count) * (-divisor) == count * divisor) by (nonlinear_arith);
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.number() == spelled(limbs@),
    0 <= 2 * value(out.size) <= place(4),
    out.negative ==> value(out.size) > 0,
))]
fn read(limbs: [u64; 4]) -> Signed {
    let long: Wide = [limbs[0], limbs[1], limbs[2], limbs[3], 0, 0, 0, 0, 0, 0];
    #[cfg(verus_keep_ghost)]
    proof! {
        zeros_above(long@, 4, 10);
        low_reads_its_limbs(long@, limbs@, 4);
        the_top_bit_tells_the_half(limbs@);
    }
    if limbs[3] < 0x8000_0000_0000_0000 { return Signed { negative: false, size: long }; }
    let turn = turn();
    Signed { negative: true, size: difference(&turn, &long) }
}

/// Two to the 256th.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures value(out) == place(4)))]
fn turn() -> Wide {
    let out: Wide = [0, 0, 0, 0, 1, 0, 0, 0, 0, 0];
    #[cfg(verus_keep_ghost)]
    proof! {
        zeros_above(out@, 5, 10);
        zeros_above(out@, 0, 4);
        assert(low(out@, 5) == low(out@, 4) + 1 * place(4));
    }
    out
}

/// None for a width that no decimal has.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(size) ==> value(size) == half(bit_width) && value(size) > 0,
    out is None ==> half(bit_width) == 0,
))]
fn half_of(bit_width: u16) -> Option<Wide> {
    let top = 0x8000_0000_0000_0000u64;
    let out: Wide = match bit_width {
        32 => return Some(of(0x8000_0000)),
        64 => [top, 0, 0, 0, 0, 0, 0, 0, 0, 0],
        128 => [0, top, 0, 0, 0, 0, 0, 0, 0, 0],
        256 => [0, 0, 0, top, 0, 0, 0, 0, 0, 0],
        _ => return None,
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        let at: nat = if bit_width == 64 { 0 } else if bit_width == 128 { 1 } else { 3 };
        places_rise(0, at);
        zeros_above(out@, at + 1, 10);
        zeros_above(out@, 0, at);
        assert(low(out@, at + 1) == low(out@, at) + out@[at as int] * place(at));
        assert(out@[at as int] * place(at) >= out@[at as int]) by (nonlinear_arith)
            requires place(at) >= 1, out@[at as int] > 0;
    }
    Some(out)
}

/// Whether a type of this width holds the number.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (-half(bit_width) <= spelled(limbs@) < half(bit_width))))]
pub fn fits(limbs: [u64; 4], bit_width: u16) -> bool {
    let number = read(limbs);
    let half = match half_of(bit_width) { Some(half) => half, None => return false };
    if number.negative { at_least(&half, &number.size) } else { !at_least(&number.size, &half) }
}

/// The limbs of the number, or none where the type does not hold it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(limbs) ==> spelled(limbs@) == number.number() && holds(shape, number.number()),
    out is None ==> !holds(shape, number.number()),
))]
pub fn settled(number: &Signed, shape: DecimalShape) -> Option<[u64; 4]> {
    let (negative, size) = (number.negative, &number.size);
    #[cfg(verus_keep_ghost)]
    proof! {
        low_is_below_its_place(size@, 10);
        halves_are_short(shape.bit_width);
    }
    // No power of ten past 640 bits limits a number of 640 bits.
    match raised(&of(1), shape.precision as i64) {
        Some(limit) => if at_least(size, &limit) { return None; },
        None => {}
    }
    let half = match half_of(shape.bit_width) { Some(half) => half, None => return None };
    if negative {
        if !at_least(&half, size) { return None; }
    } else if at_least(size, &half) {
        return None;
    }
    let long = if negative && at_least(size, &of(1)) { difference(&turn(), size) } else { *size };
    let out = [long[0], long[1], long[2], long[3]];
    #[cfg(verus_keep_ghost)]
    proof! {
        low_reads_its_limbs(out@, long@, 4);
        split(long@, 4);
        low_is_below_its_place(long@, 4);
        let more = above_of(long);
        assert(more >= 1 ==> place(4) * more >= place(4)) by (nonlinear_arith) requires place(4) >= 1;
        assert(place(4) * 0 == 0);
        assert(value(long) < place(4));
        assert(more == 0);
        assert(low(out@, 4) == value(long));
    }
    Some(out)
}

#[cfg(verus_keep_ghost)]
verus! {

/// What lies past 256 bits.
proof fn above_of(long: Wide) -> (out: int)
    ensures out == crate::wide::above(long@, 4), out >= 0,
{
    crate::wide::above_is_no_less_than_zero(long@, 4);
    crate::wide::above(long@, 4)
}

}

/// `left + right`, or none past 640 bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(result) ==> result.number() == left.number() + right.number(),
    out is None ==> size(left.number() + right.number()) >= room(),
))]
fn added(left: &Signed, right: &Signed) -> Option<Signed> {
    #[cfg(verus_keep_ghost)]
    proof! {
        low_is_below_its_place(left.size@, 10);
        low_is_below_its_place(right.size@, 10);
    }
    if left.negative == right.negative {
        return match sum(&left.size, &right.size) {
            Some(size) => Some(Signed { negative: left.negative, size }),
            None => None,
        };
    }
    Some(if at_least(&left.size, &right.size) {
        Signed { negative: left.negative, size: difference(&left.size, &right.size) }
    } else {
        Signed { negative: right.negative, size: difference(&right.size, &left.size) }
    })
}

/// The coefficient of `left + right`, or of `left - right`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(limbs) ==> spelled(limbs@) == total(left, right, subtract, shape.scale as int) && holds(shape, spelled(limbs@)),
    out matches Ok(_) ==> shape.scale >= left.scale && shape.scale >= right.scale,
    out matches Err(why) ==> why is Overflow && {
        ||| shape.scale < left.scale
        ||| shape.scale < right.scale
        ||| !holds(shape, total(left, right, subtract, shape.scale as int))
        ||| size(at(left, shape.scale as int)) >= room()
        ||| size(at(right, shape.scale as int)) >= room()
    },
))]
pub fn total_of(left: Exact, right: Exact, subtract: bool, shape: DecimalShape) -> Result<[u64; 4], DecimalFault> {
    let (left_by, right_by) = (shape.scale as i64 - left.scale as i64, shape.scale as i64 - right.scale as i64);
    if left_by < 0 || right_by < 0 { return Err(DecimalFault::Overflow); }
    let (one, other) = (read(left.limbs), read(right.limbs));
    #[cfg(verus_keep_ghost)]
    proof! {
        a_sign_goes_out(one.negative, value(one.size), up(left_by as int));
        a_sign_goes_out(other.negative, value(other.size), up(right_by as int));
        halves_are_short(shape.bit_width);
    }
    let one_size = match raised(&one.size, left_by) { Some(size) => size, None => return Err(DecimalFault::Overflow) };
    let other_size = match raised(&other.size, right_by) { Some(size) => size, None => return Err(DecimalFault::Overflow) };
    let one = Signed { negative: one.negative, size: one_size };
    let other = Signed { negative: other.negative != subtract, size: other_size };
    match added(&one, &other) {
        Some(total) => match settled(&total, shape) { Some(limbs) => Ok(limbs), None => Err(DecimalFault::Overflow) },
        None => Err(DecimalFault::Overflow),
    }
}

/// The coefficient of `left * right`, at the sum of the scales.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(limbs) ==> spelled(limbs@) == spelled(left.limbs@) * spelled(right.limbs@) && holds(shape, spelled(limbs@)),
    out matches Ok(_) ==> shape.scale == left.scale + right.scale,
    out matches Err(why) ==> why is Overflow && {
        ||| shape.scale != left.scale + right.scale
        ||| !holds(shape, spelled(left.limbs@) * spelled(right.limbs@))
    },
))]
pub fn product_of(left: Exact, right: Exact, shape: DecimalShape) -> Result<[u64; 4], DecimalFault> {
    if shape.scale as i64 != left.scale as i64 + right.scale as i64 { return Err(DecimalFault::Overflow); }
    let (one, other) = (read(left.limbs), read(right.limbs));
    let negative = one.negative != other.negative;
    #[cfg(verus_keep_ghost)]
    proof! {
        let (a, b) = (value(one.size), value(other.size));
        signs_meet(negative, other.negative, a, b);
        assert(negative != other.negative <==> one.negative);
        assert(signed(one.negative, a) * signed(other.negative, b) == signed(negative, a * b));
        assert(a * b >= 0) by (nonlinear_arith) requires a >= 0, b >= 0;
        halves_are_short(shape.bit_width);
    }
    match product(&one.size, &other.size) {
        Some(size) => match settled(&Signed { negative, size }, shape) {
            Some(limbs) => Ok(limbs),
            None => Err(DecimalFault::Overflow),
        },
        None => Err(DecimalFault::Overflow),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Parts::Both { dividend, divisor } =>
        value(dividend) == value(*left) * up(left_by as int) && value(divisor) == value(*right) * up(right_by as int),
    Parts::LongDividend => value(*left) * up(left_by as int) >= room(),
    Parts::LongDivisor => value(*right) * up(right_by as int) >= room(),
}))]
fn parts(left: &Wide, left_by: i64, right: &Wide, right_by: i64) -> Parts {
    match (raised(left, left_by), raised(right, right_by)) {
        (Some(dividend), Some(divisor)) => Parts::Both { dividend, divisor },
        (None, _) => Parts::LongDividend,
        (_, None) => Parts::LongDivisor,
    }
}

/// The numbers to divide for `left / right` at `scale`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Parts::Both { dividend, divisor } =>
        value(dividend) == size(spelled(left.limbs@)) * up(moved(left, right, scale as int))
        && value(divisor) == size(spelled(right.limbs@)) * up(-moved(left, right, scale as int)),
    Parts::LongDividend => size(spelled(left.limbs@)) * up(moved(left, right, scale as int)) >= room(),
    Parts::LongDivisor => size(spelled(right.limbs@)) * up(-moved(left, right, scale as int)) >= room(),
}))]
pub fn quotient_parts(left: Exact, right: Exact, scale: i32) -> Parts {
    let by = scale as i64 - left.scale as i64 + right.scale as i64;
    let (one, other) = (read(left.limbs), read(right.limbs));
    parts(&one.size, by, &other.size, -by)
}

/// The numbers to divide for `left % right`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Parts::Both { dividend, divisor } =>
        value(dividend) == size(spelled(left.limbs@)) * up(finer(left, right) - left.scale)
        && value(divisor) == size(spelled(right.limbs@)) * up(finer(left, right) - right.scale),
    Parts::LongDividend => size(spelled(left.limbs@)) * up(finer(left, right) - left.scale) >= room(),
    Parts::LongDivisor => size(spelled(right.limbs@)) * up(finer(left, right) - right.scale) >= room(),
}))]
pub fn remainder_parts(left: Exact, right: Exact) -> Parts {
    let (one, other) = (read(left.limbs), read(right.limbs));
    let scale = if left.scale >= right.scale { left.scale as i64 } else { right.scale as i64 };
    parts(&one.size, scale - left.scale as i64, &other.size, scale - right.scale as i64)
}

#[cfg(verus_keep_ghost)]
verus! {

/// The dividend and the divisor of `left / right`, as whole numbers.
pub open spec fn over(left: Exact, right: Exact, scale: int) -> (int, int) {
    (spelled(left.limbs@) * up(moved(left, right, scale)), spelled(right.limbs@) * up(-moved(left, right, scale)))
}

/// The dividend and the divisor of `left % right`, as whole numbers.
pub open spec fn past(left: Exact, right: Exact) -> (int, int) { (at(left, finer(left, right)), at(right, finer(left, right))) }

pub proof fn a_nearest_quotient(left: bool, right: bool, dividend: int, divisor: int, quotient: int, rest: int, out: int)
    requires
        is_division(dividend, divisor, quotient, rest),
        out == if 2 * rest >= divisor { quotient + 1 } else { quotient },
        quotient >= 0,
    ensures nearest(signed(left, dividend), signed(right, divisor), signed(left != right, out)),
{
    signs_meet(left, right, out, divisor);
    assert((quotient + 1) * divisor == quotient * divisor + divisor) by (nonlinear_arith);
    assert(quotient * divisor >= 0) by (nonlinear_arith) requires quotient >= 0, divisor > 0;
}

proof fn a_rest(left: bool, right: bool, dividend: int, divisor: int, quotient: int, rest: int)
    requires is_division(dividend, divisor, quotient, rest), quotient >= 0,
    ensures leaves(signed(left, dividend), signed(right, divisor), signed(left, rest)),
{
    signs_meet(left, right, quotient, divisor);
    assert(quotient * divisor >= 0) by (nonlinear_arith) requires quotient >= 0, divisor > 0;
    assert(times(signed(left != right, quotient), signed(right, divisor)) + signed(left, rest) == signed(left, dividend));
}

}

/// The coefficient of `left / right`, from the quotient and the rest of [`quotient_parts`].
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Err(DecimalFault::ByZero) <==> spelled(right.limbs@) == 0,
    out matches Ok(limbs) ==> holds(shape, spelled(limbs@))
        && nearest(over(left, right, shape.scale as int).0, over(left, right, shape.scale as int).1, spelled(limbs@)),
    out matches Err(DecimalFault::Overflow) ==> size(over(left, right, shape.scale as int).0) >= room()
        || exists|number: int| #[trigger] nearest(over(left, right, shape.scale as int).0, over(left, right, shape.scale as int).1, number)
            && !holds(shape, number),
    out matches Err(DecimalFault::NoDivision) ==> !is_division(size(over(left, right, shape.scale as int).0),
        size(over(left, right, shape.scale as int).1), value(*quotient), value(*rest)),
))]
pub fn quotient_of(left: Exact, right: Exact, shape: DecimalShape, quotient: &Wide, rest: &Wide) -> Result<[u64; 4], DecimalFault> {
    let (one, other) = (read(left.limbs), read(right.limbs));
    #[cfg(verus_keep_ghost)]
    proof! {
        let by = moved(left, right, shape.scale as int);
        a_sign_goes_out(one.negative, value(one.size), up(by));
        a_sign_goes_out(other.negative, value(other.size), up(-by));
        up_is_positive(by);
        up_is_positive(-by);
        halves_are_short(shape.bit_width);
        low_is_below_its_place(quotient@, 10);
        low_is_below_its_place(rest@, 10);
        assert(value(one.size) * up(by) >= 0) by (nonlinear_arith) requires value(one.size) >= 0, up(by) >= 1;
        assert(value(other.size) >= 1 ==> value(other.size) * up(-by) >= 1) by (nonlinear_arith) requires up(-by) >= 1;
    }
    if !at_least(&other.size, &of(1)) { return Err(DecimalFault::ByZero); }
    let negative = one.negative != other.negative;
    let near = match quotient_parts(left, right, shape.scale) {
        Parts::LongDividend => return Err(DecimalFault::Overflow),
        // Not half of the last place.
        Parts::LongDivisor => of(0),
        Parts::Both { dividend, divisor } => {
            if !divides(&dividend, &divisor, quotient, rest) { return Err(DecimalFault::NoDivision); }
            let rounds_up = match sum(rest, rest) { Some(twice) => at_least(&twice, &divisor), None => true };
            #[cfg(verus_keep_ghost)]
            proof! {
                low_is_below_its_place(divisor@, 10);
                let near = if rounds_up { value(*quotient) + 1 } else { value(*quotient) };
                a_nearest_quotient(one.negative, other.negative, value(dividend), value(divisor), value(*quotient), value(*rest), near);
                assert(value(*quotient) * 1 == value(*quotient));
            }
            if !rounds_up {
                *quotient
            } else {
                match times_plus(quotient, 1, 1) {
                    Some(near) => near,
                    None => {
                        #[cfg(verus_keep_ghost)]
                        proof! {
                            let n = signed(negative, value(*quotient) + 1);
                            assert(nearest(over(left, right, shape.scale as int).0, over(left, right, shape.scale as int).1, n));
                            assert(!holds(shape, n));
                        }
                        return Err(DecimalFault::Overflow);
                    }
                }
            }
        }
    };
    let near = Signed { negative, size: near };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(0 * over(left, right, shape.scale as int).1 == 0);
        assert(nearest(over(left, right, shape.scale as int).0, over(left, right, shape.scale as int).1, near.number()));
    }
    match settled(&near, shape) { Some(limbs) => Ok(limbs), None => Err(DecimalFault::Overflow) }
}

/// The number one, over which a decimal is brought to another scale.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures spelled(out.limbs@) == 1, out.scale == 0))]
pub fn one() -> Exact {
    let out = Exact { limbs: [1, 0, 0, 0], scale: 0 };
    #[cfg(verus_keep_ghost)]
    proof! {
        zeros_above(out.limbs@, 1, 4);
        assert(low(out.limbs@, 1) == low(out.limbs@, 0) + 1 * place(0));
        places_rise(0, 4);
    }
    out
}

/// The coefficient of a decimal or an integer at the scale of the type, from the quotient and the rest of
/// [`quotient_parts`] over [`one`]. It is the nearest number of the last place, a half away from zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(limbs) ==> holds(shape, spelled(limbs@))
        && nearest(at(number, shape.scale as int), up(number.scale - shape.scale), spelled(limbs@)),
    !(out matches Err(DecimalFault::ByZero)),
    out matches Err(DecimalFault::Overflow) ==> size(at(number, shape.scale as int)) >= room()
        || exists|other: int| #[trigger] nearest(at(number, shape.scale as int), up(number.scale - shape.scale), other)
            && !holds(shape, other),
    out matches Err(DecimalFault::NoDivision) ==> !is_division(size(at(number, shape.scale as int)),
        up(number.scale - shape.scale), value(*quotient), value(*rest)),
))]
pub fn rescaled(number: Exact, shape: DecimalShape, quotient: &Wide, rest: &Wide) -> Result<[u64; 4], DecimalFault> {
    let unit = one();
    #[cfg(verus_keep_ghost)]
    proof! {
        let places = up(number.scale - shape.scale);
        up_is_positive(number.scale - shape.scale);
        assert(1 * places == places);
    }
    quotient_of(number, unit, shape, quotient, rest)
}

/// The coefficient of `left % right`, at the finer scale of the two, from the rest of [`remainder_parts`].
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Err(DecimalFault::ByZero) <==> spelled(right.limbs@) == 0,
    out matches Ok(limbs) ==> holds(shape, spelled(limbs@)) && shape.scale == finer(left, right)
        && leaves(past(left, right).0, past(left, right).1, spelled(limbs@)),
    out matches Err(DecimalFault::Overflow) ==> size(past(left, right).0) >= room() || shape.scale != finer(left, right)
        || exists|number: int| #[trigger] leaves(past(left, right).0, past(left, right).1, number) && !holds(shape, number),
    out matches Err(DecimalFault::NoDivision) ==>
        !is_division(size(past(left, right).0), size(past(left, right).1), value(*quotient), value(*rest)),
))]
pub fn remainder_of(left: Exact, right: Exact, shape: DecimalShape, quotient: &Wide, rest: &Wide) -> Result<[u64; 4], DecimalFault> {
    let (one, other) = (read(left.limbs), read(right.limbs));
    #[cfg(verus_keep_ghost)]
    proof! {
        let scale = finer(left, right);
        a_sign_goes_out(one.negative, value(one.size), up(scale - left.scale));
        a_sign_goes_out(other.negative, value(other.size), up(scale - right.scale));
        up_is_positive(scale - left.scale);
        up_is_positive(scale - right.scale);
        halves_are_short(shape.bit_width);
        low_is_below_its_place(quotient@, 10);
        low_is_below_its_place(rest@, 10);
        assert(value(one.size) * up(scale - left.scale) >= 0) by (nonlinear_arith)
            requires value(one.size) >= 0, up(scale - left.scale) >= 1;
        assert(value(other.size) >= 1 ==> value(other.size) * up(scale - right.scale) >= 1) by (nonlinear_arith)
            requires up(scale - right.scale) >= 1;
        assert(value(one.size) * 1 == value(one.size) && value(other.size) * 1 == value(other.size));
    }
    if !at_least(&other.size, &of(1)) { return Err(DecimalFault::ByZero); }
    if shape.scale != (if left.scale >= right.scale { left.scale } else { right.scale }) { return Err(DecimalFault::Overflow); }
    let left_over = match remainder_parts(left, right) {
        Parts::LongDividend => return Err(DecimalFault::Overflow),
        // The divisor is the coarser one and longer than the dividend, which is left whole.
        Parts::LongDivisor => {
            #[cfg(verus_keep_ghost)]
            proof! {
                let divisor = value(other.size) * up(finer(left, right) - right.scale);
                assert(0 * divisor == 0);
                a_rest(one.negative, other.negative, value(one.size), divisor, 0, value(one.size));
            }
            one.size
        }
        Parts::Both { dividend, divisor } => {
            if !divides(&dividend, &divisor, quotient, rest) { return Err(DecimalFault::NoDivision); }
            #[cfg(verus_keep_ghost)]
            proof! { a_rest(one.negative, other.negative, value(dividend), value(divisor), value(*quotient), value(*rest)); }
            *rest
        }
    };
    let left_over = Signed { negative: one.negative, size: left_over };
    #[cfg(verus_keep_ghost)]
    proof! { assert(leaves(past(left, right).0, past(left, right).1, left_over.number())); }
    match settled(&left_over, shape) { Some(limbs) => Ok(limbs), None => Err(DecimalFault::Overflow) }
}

/// Which whole number beside a decimal is meant.
#[derive(Clone, Copy)]
pub enum Toward {
    /// The greatest one that is not above it.
    Below,
    /// The least one that is not below it.
    Above,
    /// The nearest one, a half away from zero.
    Nearest,
}

#[cfg(verus_keep_ghost)]
verus! {

/// `out` is the whole number beside `number / unit`.
pub open spec fn whole(number: int, unit: int, to: Toward, out: int) -> bool {
    match to {
        Toward::Below => times(out, unit) <= number < times(out + 1, unit),
        Toward::Above => times(out - 1, unit) < number <= times(out, unit),
        Toward::Nearest => nearest(number, unit, out),
    }
}

proof fn a_whole_number(negative: bool, number: int, unit: int, quotient: int, rest: int, to: Toward, out: int)
    requires
        is_division(number, unit, quotient, rest), quotient >= 0, unit >= 2,
        out == quotient + if match to {
            Toward::Below => negative && rest > 0,
            Toward::Above => !negative && rest > 0,
            Toward::Nearest => 2 * rest >= unit,
        } { 1int } else { 0 },
    ensures whole(signed(negative, number), unit, to, signed(negative, out)), 0 <= out <= number,
{
    let near = signed(negative, out);
    a_nearest_quotient(negative, false, number, unit, quotient, rest, if 2 * rest >= unit { quotient + 1 } else { quotient });
    a_sign_goes_out(negative, out, unit);
    assert((quotient + 1) * unit == quotient * unit + unit) by (nonlinear_arith);
    assert((near + 1) * unit == near * unit + unit) by (nonlinear_arith);
    assert((near - 1) * unit == near * unit - unit) by (nonlinear_arith);
    assert(quotient * unit >= 2 * quotient) by (nonlinear_arith) requires quotient >= 0, unit >= 2;
}

/// 78 digits are more than 256 bits hold, and half of 256 bits is where the sign begins.
proof fn a_short_number_is_held(limbs: Seq<u64>)
    requires limbs.len() == 4,
    ensures -half(256) <= spelled(limbs) < half(256), half(256) < up(78),
{
    a_long_power();
    low_is_below_its_place(limbs, 4);
    assert(place(4) == place(3) * base());
    assert(2 * (0x8000_0000_0000_0000 * place(3)) == place(3) * base()) by (nonlinear_arith);
}

}

/// The scale of the whole number beside a decimal. A decimal without a fraction stays as it is.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <= 0, out <= scale, out == 0 || out == scale))]
pub fn whole_scale(scale: i32) -> i32 { if scale > 0 { 0 } else { scale } }

/// The numbers to divide for the whole number beside a decimal of this scale.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Parts::Both { dividend, divisor } => value(dividend) == size(spelled(limbs@)) && value(divisor) == up(scale as int),
    Parts::LongDividend => false,
    Parts::LongDivisor => up(scale as int) >= room(),
}))]
pub fn whole_parts(limbs: [u64; 4], scale: i32) -> Parts {
    let number = read(limbs);
    #[cfg(verus_keep_ghost)]
    proof! {
        halves_are_short(256);
        assert(value(number.size) * 1 == value(number.size));
        assert(1 * up(scale as int) == up(scale as int));
    }
    parts(&number.size, 0, &of(1), scale as i64)
}

/// The whole number beside a decimal of this scale, from the quotient and the rest of [`whole_parts`], or none where they
/// are not those of the division. It is no longer than the decimal and has its sign, so each type that holds the decimal
/// holds it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(near) ==> whole(spelled(limbs@), up(scale as int), to, spelled(near@))
        && size(spelled(near@)) <= size(spelled(limbs@))
        && (spelled(near@) == 0 || (spelled(near@) < 0) == (spelled(limbs@) < 0)),
    out is None ==> !is_division(size(spelled(limbs@)), up(scale as int), value(*quotient), value(*rest)),
))]
pub fn whole_of(limbs: [u64; 4], scale: i32, to: Toward, quotient: &Wide, rest: &Wide) -> Option<[u64; 4]> {
    #[cfg(verus_keep_ghost)]
    proof! {
        a_short_number_is_held(limbs@);
        assert(times(spelled(limbs@), 1) == spelled(limbs@));
        assert(times(spelled(limbs@) + 1, 1) == spelled(limbs@) + 1);
        assert(times(spelled(limbs@) - 1, 1) == spelled(limbs@) - 1);
        assert(spelled(limbs@) * 1 - spelled(limbs@) == 0);
    }
    if scale <= 0 { return Some(limbs); }
    let number = read(limbs);
    #[cfg(verus_keep_ghost)]
    proof! {
        halves_are_short(256);
        low_is_below_its_place(quotient@, 10);
        low_is_below_its_place(rest@, 10);
        tens_rise(1, scale as nat);
        assert(tens(1) == 10 * tens(0));
        assert(0 * up(scale as int) == 0);
    }
    let (quotient, rest, far) = match whole_parts(limbs, scale) {
        Parts::LongDividend => return None,
        // The decimal is less than half of one.
        Parts::LongDivisor => (of(0), number.size, false),
        Parts::Both { dividend, divisor } => {
            if !divides(&dividend, &divisor, quotient, rest) { return None; }
            #[cfg(verus_keep_ghost)]
            proof! { low_is_below_its_place(divisor@, 10); }
            let far = match sum(rest, rest) { Some(double) => at_least(&double, &divisor), None => true };
            (*quotient, *rest, far)
        }
    };
    let left_over = at_least(&rest, &of(1));
    let further = match to {
        Toward::Below => number.negative && left_over,
        Toward::Above => !number.negative && left_over,
        Toward::Nearest => far,
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        let near = value(quotient) + if further { 1int } else { 0 };
        a_whole_number(number.negative, value(number.size), up(scale as int), value(quotient), value(rest), to, near);
        assert(value(quotient) * 1 == value(quotient));
    }
    let near = if further {
        match times_plus(&quotient, 1, 1) { Some(near) => near, None => return None }
    } else {
        quotient
    };
    settled(&Signed { negative: number.negative, size: near }, DecimalShape { precision: 78, scale: 0, bit_width: 256 })
}

/// `-number`, or its size, or none where the type does not hold it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(result) ==> holds(shape, spelled(result@))
        && spelled(result@) == if absolute { size(spelled(limbs@)) } else { -spelled(limbs@) },
    out is None ==> !holds(shape, if absolute { size(spelled(limbs@)) } else { -spelled(limbs@) }),
))]
pub fn sign_changed(limbs: [u64; 4], absolute: bool, shape: DecimalShape) -> Option<[u64; 4]> {
    let number = read(limbs);
    settled(&Signed { negative: !absolute && !number.negative, size: number.size }, shape)
}

/// The coefficient at `by` more places in 256 bits, or none where it needs more.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(result) ==> spelled(result@) == spelled(limbs@) * up(by as int),
    out is None ==> !(-half(256) <= spelled(limbs@) * up(by as int) < half(256)),
))]
pub fn at_more_places(limbs: [u64; 4], by: i64) -> Option<[u64; 4]> {
    let number = read(limbs);
    // 78 digits are more than 256 bits hold.
    let shape = DecimalShape { precision: 78, scale: 0, bit_width: 256 };
    #[cfg(verus_keep_ghost)]
    proof! {
        a_sign_goes_out(number.negative, value(number.size), up(by as int));
        halves_are_short(256);
        a_long_power();
    }
    match raised(&number.size, by) {
        Some(size) => settled(&Signed { negative: number.negative, size }, shape),
        None => None,
    }
}

#[cfg(verus_keep_ghost)]
verus! {

proof fn a_long_power()
    ensures half(256) < up(78),
{
    assert(half(256) == 57896044618658097711785492504343953926634992332820282019728792003956564819968int) by (compute);
    assert(tens(78) == 1000000000000000000000000000000000000000000000000000000000000000000000000000000int) by (compute);
}

}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn quotient_powers_wider_than_32_bits_do_not_wrap() {
    let one = |scale| Exact { limbs: [1, 0, 0, 0], scale };
    let (low, high) = (one(i32::MIN), one(i32::MAX));
    assert!(matches!(quotient_parts(low, high, 6), Parts::LongDividend));
    assert!(matches!(quotient_parts(high, low, 6), Parts::LongDivisor));
    let zero = Exact { limbs: [0; 4], scale: i32::MIN };
    let Parts::Both { dividend, divisor } = quotient_parts(zero, high, 6) else { panic!() };
    assert_eq!((dividend, divisor), (of(0), of(1)));
    let Parts::Both { dividend, divisor } = quotient_parts(one(3), one(-4), 6) else { panic!() };
    assert_eq!((dividend, divisor), (of(1), of(10)));
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_quotient_counts_only_as_the_quotient() {
    let number = |value: i64, scale| Exact { limbs: [value as u64, (value >> 63) as u64, (value >> 63) as u64, (value >> 63) as u64], scale };
    let shape = |scale| DecimalShape { precision: 32, scale, bit_width: 128 };
    let (seven, two) = (number(-7, 0), number(2, 0));
    assert_eq!(quotient_of(seven, two, shape(0), &of(3), &of(1)), Ok(number(-4, 0).limbs));
    assert_eq!(quotient_of(seven, two, shape(0), &of(2), &of(3)), Err(DecimalFault::NoDivision));
    assert_eq!(remainder_of(seven, two, shape(0), &of(3), &of(1)), Ok(number(-1, 0).limbs));
    assert_eq!(quotient_of(seven, number(0, 0), shape(0), &of(0), &of(0)), Err(DecimalFault::ByZero));
    assert_eq!(rescaled(number(-25, 1), shape(0), &of(2), &of(5)), Ok(number(-3, 0).limbs));
    assert_eq!(rescaled(number(25, 1), shape(0), &of(2), &of(4)), Err(DecimalFault::NoDivision));
    // The two parts of the sum need 96 digits each, and the sum none.
    let (one, other) = (number(i64::MAX, 0), number(i64::MIN + 1, 0));
    assert_eq!(total_of(one, other, false, shape(77)), Ok([0; 4]));
    assert_eq!(total_of(one, other, true, shape(0)), Ok([u64::MAX - 1, 0, 0, 0]));
    assert_eq!(total_of(one, two, false, shape(300)), Err(DecimalFault::Overflow));
    assert_eq!(product_of(seven, seven, shape(0)), Ok(number(49, 0).limbs));
    assert_eq!(sign_changed(number(i64::MIN, 0).limbs, false, DecimalShape { precision: 19, scale: 0, bit_width: 64 }), None);
    // -7.5 has the quotient 7 and the rest 5.
    for (to, whole) in [(Toward::Below, -8), (Toward::Above, -7), (Toward::Nearest, -8)] {
        assert_eq!(whole_of(number(-75, 1).limbs, 1, to, &of(7), &of(5)), Some(number(whole, 0).limbs));
        assert_eq!(whole_of(number(-75, 1).limbs, 1, to, &of(6), &of(15)), None);
        assert_eq!(whole_of(number(-75, 1).limbs, -1, to, &of(0), &of(0)), Some(number(-75, 0).limbs));
    }
    assert_eq!(whole_of(number(1, 0).limbs, i32::MAX, Toward::Above, &of(0), &of(0)), Some(number(1, 0).limbs));
    assert_eq!(whole_of(number(-1, 0).limbs, i32::MAX, Toward::Nearest, &of(0), &of(0)), Some([0; 4]));
}
