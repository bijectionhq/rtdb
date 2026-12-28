//! The coefficient of one decimal value at another scale.
//!
//! The Verus area is `typed_steps`. The arithmetic is that of `rtdb_scalar::whole_part`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_scalar::whole_part::nearest_whole;
#[cfg(verus_keep_ghost)]
use rtdb_scalar::{tens::{tens, tens_rise}, whole_part::{rounds, size}};

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Unscaled {
    /// The value has more decimal places than the scale.
    Rounds,
    /// The coefficient lies outside the signed 128-bit integers.
    TooWide,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn shifted(coefficient: int, places: int) -> int { coefficient * tens(places as nat) }

/// `to` at the scale `to_scale` is the value of `from` at `from_scale`.
pub open spec fn same_value(from: int, from_scale: int, to: int, to_scale: int) -> bool {
    if from_scale > to_scale { shifted(to, from_scale - to_scale) == from } else { to == shifted(from, to_scale - from_scale) }
}

/// The nearest integer to an exact quotient is the quotient.
proof fn nearest_is_exact(coefficient: int, power: int, exact: int, whole: int)
    requires
        power >= 1,
        exact * power == coefficient,
        rounds(size(coefficient), power, size(whole)),
        whole < 0 ==> coefficient < 0,
        whole > 0 ==> coefficient > 0,
    ensures whole == exact,
{
    let (e, w) = (size(exact), size(whole));
    if exact < 0 {
        assert(exact * power < 0 && (-exact) * power == -(exact * power)) by (nonlinear_arith) requires exact <= -1, power >= 1;
    } else {
        assert(exact * power >= 0) by (nonlinear_arith) requires exact >= 0, power >= 1;
        assert(exact > 0 ==> exact * power > 0) by (nonlinear_arith) requires power >= 1;
    }
    assert(size(coefficient) == e * power);
    assert(w <= e) by (nonlinear_arith)
        requires power * (2 * w - 1) <= 2 * (e * power), power >= 1;
    assert(e <= w) by (nonlinear_arith)
        requires 2 * (e * power) < power * (2 * w + 1), power >= 1;
}
}

/// The coefficient at the scale `to` of the value that `coefficient` has at the scale `from`. It never rounds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Ok(whole) ==> same_value(coefficient as int, from as int, whole as int, to as int),
        out matches Err(Unscaled::Rounds) ==>
            from > to && forall|whole: int| #[trigger] shifted(whole, from - to) != coefficient,
        out matches Err(Unscaled::TooWide) ==> from <= to && {
            let whole = shifted(coefficient as int, to - from);
            whole < i128::MIN || whole > i128::MAX
        },
))]
pub(super) fn rescaled(coefficient: i128, from: u8, to: u8) -> Result<i128, Unscaled> {
    let drop = from as i32 - to as i32;
    #[cfg(verus_keep_ghost)]
    proof! { assert(tens(0) == 1); tens_rise(0, (if drop > 0 { drop as int } else { 0 }) as nat); }
    let Some(whole) = nearest_whole(coefficient, drop) else { return Err(Unscaled::TooWide) };
    if drop <= 0 {
        return Ok(whole);
    }
    match nearest_whole(whole, -drop) {
        Some(back) if back == coefficient => return Ok(whole),
        _ => {},
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|exact: int| #[trigger] shifted(exact, from - to) != coefficient by {
            if shifted(exact, from - to) == coefficient {
                nearest_is_exact(coefficient as int, tens(drop as nat), exact, whole as int);
            }
        }
    }
    Err(Unscaled::Rounds)
}
