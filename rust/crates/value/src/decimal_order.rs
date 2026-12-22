//! The exact order of two decimals with `i128` coefficients.
//!
//! A decimal is `coefficient * 10^-scale`. Two decimals order as their coefficients do once both are written at the
//! larger scale (`decimal_order`), so `1.0` and `1.00` are the same value. [`decimals`] decides it within `i128`: the
//! signs first (a positive power of ten keeps a sign), then the coefficients, multiplying the one at the smaller scale
//! by ten once per scale step and answering `None` when that leaves `i128`; `order.rs` then compares as big integers.
//! Verus area `decimal_order` proves `decimals` against `decimal_order`, and link area `decimal_order` proves the spec
//! equal to Lean `RTDB.Query.Relational.decimalOrder`, where `decimalOrder_rescale` shows trailing zeros never move a
//! decimal and `coefficients_misorder` shows that the unscaled coefficients would.

#![allow(unexpected_cfgs)]

use crate::scalar_order;
use crate::truth::Order;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `10^exponent`.
pub open spec fn ten_to(exponent: nat) -> int
    decreases exponent,
{
    if exponent == 0 { 1 } else { 10 * ten_to((exponent - 1) as nat) }
}

/// The order of two integers by value.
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
pub open spec fn decimal_order(left: int, left_scale: int, right: int, right_scale: int) -> Order {
    if right_scale <= left_scale {
        by_value(left, right * ten_to((left_scale - right_scale) as nat))
    } else {
        by_value(left * ten_to((right_scale - left_scale) as nat), right)
    }
}

/// A power of ten is positive.
pub proof fn ten_to_positive(exponent: nat)
    ensures ten_to(exponent) >= 1,
    decreases exponent,
{
    if exponent > 0 {
        ten_to_positive((exponent - 1) as nat);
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

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::decimals;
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
}
