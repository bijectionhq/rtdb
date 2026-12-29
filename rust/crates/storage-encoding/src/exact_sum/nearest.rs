//! The binary64 nearest to an exact value, ties to even.
//!
//! An exact value is cut into whole steps of one power of two and a rest. [`nearest`] rounds the count of steps and
//! encodes it. [`rounds`] says what a rounded answer is, against every finite double: none is nearer, and of two that are
//! equally near the even one is taken. A value from half a step past the largest double on becomes an infinity.
//!
//! Values are counted in units of 2^-1074, so every finite double is a whole number of units
//! (`float_bits::scaled_of`). The Verus area is `exact_sum`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
#[cfg(verus_keep_ghost)]
use rtdb_value::{float_bits::{field_of, fraction_of, magnitude_of, place_of, scale, significand_of}, scalar_order::{scale_adds, scale_grows, scale_positive}};

/// The bits of positive infinity.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const INFINITE: u64 = 0x7ff0_0000_0000_0000;

/// What lies past the whole steps, against half a step.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Rest {
    Less,
    Half,
    More,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The value of a finite double without a sign, in units.
pub open spec fn units(bits: u64) -> int { (significand_of(bits) * scale(place_of(bits))) as int }

/// `n / d` is `kept` steps of `2^place` units and `rest`.
pub open spec fn steps(n: int, d: int, kept: int, place: nat, rest: Rest) -> bool {
    let step = d * scale(place);
    let past = n - kept * step;
    &&& d > 0 && 0 <= past < step
    &&& match rest {
        Rest::Less => 2 * past < step,
        Rest::Half => 2 * past == step,
        Rest::More => 2 * past > step,
    }
}

spec fn times(count: int, step: int) -> int { count * step }

pub open spec fn far(a: int, b: int) -> int { if a < b { b - a } else { a - b } }

/// `n / d` lies no farther from `bits` than from `other`. A tie goes to the even one.
pub open spec fn no_farther(n: int, d: int, bits: u64, other: u64) -> bool {
    let here = far(n, units(bits) * d);
    let there = far(n, units(other) * d);
    here < there || here == there && (units(other) == units(bits) || bits % 2 == 0)
}

/// Twice the first value that rounds to infinity: half a step past the largest double.
pub open spec fn edge() -> int { (0x3f_ffff_ffff_ffff * scale(2045)) as int }

/// `bits` is `n / d` rounded once to binary64, ties to even.
pub open spec fn rounds(n: int, d: int, bits: u64) -> bool {
    if bits == INFINITE { 2 * n >= edge() * d }
    else { bits < INFINITE && 2 * n < edge() * d && forall|other: u64| other < INFINITE ==> #[trigger] no_farther(n, d, bits, other) }
}

/// The step counts that [`nearest`] is asked about: 53 bits, or fewer in the lowest place.
pub open spec fn normal(kept: int, place: nat) -> bool { 0 <= kept < 0x20_0000_0000_0000 && (place > 0 ==> kept >= 0x10_0000_0000_0000) }

/// The bits of `count` steps of `2^place`, where the count may have grown to 2^53.
proof fn encoded(count: int, place: nat, bits: u64)
    requires
        0 <= count <= 0x20_0000_0000_0000, place > 0 ==> count >= 0x10_0000_0000_0000, place <= 2045,
        bits == place * 0x10_0000_0000_0000 + count, bits < INFINITE,
    ensures units(bits) == count * scale(place),
{
    assert(magnitude_of(bits) == bits);
    let field = field_of(bits);
    assert(scale(place + 1) == 2 * scale(place));
    if count < 0x10_0000_0000_0000 {
        assert(field == 0 && fraction_of(bits) == count);
    } else if count < 0x20_0000_0000_0000 {
        assert(field == place + 1);
        assert(fraction_of(bits) == count - 0x10_0000_0000_0000);
    } else {
        assert(field == place + 2);
        assert(fraction_of(bits) == 0);
        assert(place_of(bits) == place + 1);
        assert(0x10_0000_0000_0000 * (2 * scale(place)) == 0x20_0000_0000_0000 * scale(place)) by (nonlinear_arith);
    }
}

/// A double is a whole number of steps, or it lies below the least step count of 53 bits.
proof fn beside_the_steps(other: u64, kept: int, place: nat) -> (count: int)
    requires other < INFINITE, normal(kept, place),
    ensures units(other) == count * scale(place) || units(other) < kept * scale(place),
{
    let (significand, at) = (significand_of(other) as int, place_of(other));
    assert(magnitude_of(other) == other);
    assert(0 <= significand < 0x20_0000_0000_0000);
    if at >= place {
        let up = (at - place) as nat;
        scale_adds(up, place);
        assert(up + place == at);
        assert(significand * (scale(up) * scale(place)) == (significand * scale(up)) * scale(place)) by (nonlinear_arith);
        significand * scale(up)
    } else {
        let under = (place - 1) as nat;
        scale_grows(at, under);
        scale_positive(at);
        scale_positive(under);
        assert(scale(place) == 2 * scale(under));
        assert(significand * scale(at) < kept * (2 * scale(under))) by (nonlinear_arith)
            requires 0 <= significand < 0x20_0000_0000_0000, kept >= 0x10_0000_0000_0000, 1 <= scale(at) <= scale(under);
        0
    }
}

/// The nearest whole count beside one other value.
proof fn beside_one_value(n: int, step: int, kept: int, count: int, value: int, other: int, even: bool)
    requires
        step > 0, 0 <= n - kept * step < step,
        count == kept && 2 * (n - kept * step) <= step || count == kept + 1 && 2 * (n - kept * step) >= step,
        2 * (n - kept * step) == step ==> even,
        value == count * step,
        other < kept * step || exists|j: int| other == #[trigger] times(j, step),
    ensures far(n, value) < far(n, other) || far(n, value) == far(n, other) && (other == value || even),
{
    let past = n - kept * step;
    assert((kept + 1) * step == kept * step + step) by (nonlinear_arith);
    if other >= kept * step {
        let j = choose|j: int| other == #[trigger] times(j, step);
        assert(j >= kept) by (nonlinear_arith) requires j * step >= kept * step, step > 0;
        if j > kept + 1 {
            assert(j * step >= (kept + 2) * step) by (nonlinear_arith) requires j >= kept + 2, step > 0;
            assert((kept + 2) * step == kept * step + 2 * step) by (nonlinear_arith);
        }
    }
}

}

/// The bits of `kept` steps of `2^place` units and `rest`, rounded once to binary64 with ties to even.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires normal(kept as int, place as nat),
    ensures
        out <= INFINITE,
        forall|n: int, d: int| #[trigger] steps(n, d, kept as int, place as nat, rest) ==> rounds(n, d, out),
))]
pub fn nearest(kept: u64, place: u32, rest: Rest) -> u64 {
    if place > 2045 {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|n: int, d: int| #[trigger] steps(n, d, kept as int, place as nat, rest) implies rounds(n, d, INFINITE) by {
                let (low, high) = (scale(2045) as int, scale(place as nat) as int);
                assert(scale(2046) == 2 * scale(2045));
                scale_grows(2046, place as nat);
                scale_positive(2045);
                assert(2 * (kept * (d * high)) >= (0x3f_ffff_ffff_ffff * low) * d) by (nonlinear_arith)
                    requires kept >= 0x10_0000_0000_0000, high >= 2 * low, low >= 1, d > 0;
            }
        }
        return INFINITE;
    }
    let up = match rest {
        Rest::Less => false,
        Rest::Half => kept % 2 == 1,
        Rest::More => true,
    };
    let count = if up { kept + 1 } else { kept };
    let out = place as u64 * 0x10_0000_0000_0000 + count;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|n: int, d: int| #[trigger] steps(n, d, kept as int, place as nat, rest) implies rounds(n, d, out) by {
            let whole = scale(place as nat) as int;
            let step = d * whole;
            let past = n - kept * step;
            let (low, top) = (scale(2045) as int, 0x3f_ffff_ffff_ffffint);
            scale_positive(place as nat);
            assert((top * low) * d == top * (d * low)) by (nonlinear_arith);
            if out == INFINITE {
                assert(place == 2045 && kept == 0x1f_ffff_ffff_ffff && up);
                assert(2 * n >= top * step) by (nonlinear_arith)
                    requires n == kept * step + past, 2 * past >= step, kept == 0x1f_ffff_ffff_ffff, top == 0x3f_ffff_ffff_ffff;
            } else {
                if place == 2045 {
                    assert(2 * n < top * step) by (nonlinear_arith)
                        requires
                            n == kept * step + past, past < step, step > 0, top == 0x3f_ffff_ffff_ffff,
                            kept < 0x1f_ffff_ffff_ffff || kept == 0x1f_ffff_ffff_ffff && 2 * past < step;
                } else {
                    scale_grows((place + 1) as nat, 2045);
                    assert(scale((place + 1) as nat) == 2 * scale(place as nat));
                    assert(2 * n < top * (d * low)) by (nonlinear_arith)
                        requires
                            n == kept * step + past, past < step, step == d * whole, kept < 0x20_0000_0000_0000,
                            2 * whole <= low, d > 0, whole >= 1, top == 0x3f_ffff_ffff_ffff;
                }
                encoded(count as int, place as nat, out);
                assert forall|other: u64| other < INFINITE implies #[trigger] no_farther(n, d, out, other) by {
                    let j = beside_the_steps(other, kept as int, place as nat);
                    assert((count * whole) * d == count * step) by (nonlinear_arith) requires step == d * whole;
                    assert((kept * whole) * d == kept * step) by (nonlinear_arith) requires step == d * whole;
                    if units(other) == j * whole {
                        assert((j * whole) * d == times(j, step)) by (nonlinear_arith) requires step == d * whole, times(j, step) == j * step;
                    } else {
                        assert(units(other) * d < (kept * whole) * d) by (nonlinear_arith)
                            requires units(other) < kept * whole, d > 0;
                    }
                    beside_one_value(n, step, kept as int, count as int, units(out) * d, units(other) * d, out % 2 == 0);
                    assert(units(other) * d == units(out) * d ==> units(other) == units(out)) by (nonlinear_arith) requires d > 0;
                }
            }
        }
    }
    out
}
