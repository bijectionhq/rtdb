//! How the whole part of a decimal is computed from its coefficient and scale.
//!
//! A decimal is its coefficient over a power of ten, and its whole part truncates toward zero (`whole_of`). `whole_part`
//! says by which power the coefficient is divided or multiplied, and where no arithmetic is needed. It holds for each
//! coefficient of at most 256 bits. `verification/verus/whole_part` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What gives the whole part of a coefficient that is not zero.
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
#[derive(Clone, Copy)]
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

pub open spec fn tens(power: nat) -> int
    decreases power,
{
    if power == 0 { 1 } else { 10 * tens((power - 1) as nat) }
}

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

pub proof fn tens_rise(low: nat, high: nat)
    requires low <= high,
    ensures 1 <= tens(low) <= tens(high),
    decreases high,
{
    if high == 0 {
    } else if low == high {
        tens_rise((low - 1) as nat, (high - 1) as nat);
    } else {
        tens_rise(low, (high - 1) as nat);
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
