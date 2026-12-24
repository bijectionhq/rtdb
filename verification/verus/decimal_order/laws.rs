// The order of decimals is an order of values, whatever scales they are written at: a sort and a page continuation that
// share it can neither skip nor repeat a row.

use crate::production::{by_value, decimal_order, reduced_form, ten_to, ten_to_add, ten_to_positive};
use crate::scalar_order::reverse_order;
use crate::truth::Order;
use vstd::prelude::*;

verus! {

proof fn a_factor_keeps_the_order(left: int, right: int, factor: int)
    requires factor >= 1,
    ensures by_value(left * factor, right * factor) == by_value(left, right),
{
    assert(left < right ==> left * factor < right * factor) by (nonlinear_arith) requires factor >= 1;
    assert(right < left ==> right * factor < left * factor) by (nonlinear_arith) requires factor >= 1;
}

/// Any scale that holds both decimals shows their order.
proof fn at_one_scale(left: int, left_scale: int, right: int, right_scale: int, scale: int)
    requires left_scale <= scale, right_scale <= scale,
    ensures
        decimal_order(left, left_scale, right, right_scale)
            == by_value(left * ten_to((scale - left_scale) as nat), right * ten_to((scale - right_scale) as nat)),
{
    if right_scale <= left_scale {
        let (own, more) = ((left_scale - right_scale) as nat, (scale - left_scale) as nat);
        ten_to_add(own, more);
        ten_to_positive(more);
        assert(own + more == (scale - right_scale) as nat);
        a_factor_keeps_the_order(left, right * ten_to(own), ten_to(more));
        assert((right * ten_to(own)) * ten_to(more) == right * (ten_to(own) * ten_to(more))) by (nonlinear_arith);
    } else {
        let (own, more) = ((right_scale - left_scale) as nat, (scale - right_scale) as nat);
        ten_to_add(own, more);
        ten_to_positive(more);
        assert(own + more == (scale - left_scale) as nat);
        a_factor_keeps_the_order(left * ten_to(own), right, ten_to(more));
        assert((left * ten_to(own)) * ten_to(more) == left * (ten_to(own) * ten_to(more))) by (nonlinear_arith);
    }
}

spec fn widest(a: int, b: int, c: int) -> int {
    let ab = if a < b { b } else { a };
    if ab < c { c } else { ab }
}

pub proof fn the_order_is_mirrored(left: int, left_scale: int, right: int, right_scale: int)
    ensures
        decimal_order(left, left_scale, right, right_scale)
            == reverse_order(decimal_order(right, right_scale, left, left_scale)),
{
    let scale = widest(left_scale, right_scale, right_scale);
    at_one_scale(left, left_scale, right, right_scale, scale);
    at_one_scale(right, right_scale, left, left_scale, scale);
}

/// The order is transitive, and two decimals tie across a third exactly where both tie with it.
pub proof fn the_order_is_transitive(a: int, a_scale: int, b: int, b_scale: int, c: int, c_scale: int)
    requires
        decimal_order(a, a_scale, b, b_scale) != Order::Greater,
        decimal_order(b, b_scale, c, c_scale) != Order::Greater,
    ensures
        decimal_order(a, a_scale, c, c_scale) != Order::Greater,
        (decimal_order(a, a_scale, c, c_scale) == Order::Equal)
            == (decimal_order(a, a_scale, b, b_scale) == Order::Equal && decimal_order(b, b_scale, c, c_scale) == Order::Equal),
{
    let scale = widest(a_scale, b_scale, c_scale);
    at_one_scale(a, a_scale, b, b_scale, scale);
    at_one_scale(b, b_scale, c, c_scale, scale);
    at_one_scale(a, a_scale, c, c_scale, scale);
}

proof fn more_places_end_in_a_zero(left: int, left_scale: int, right: int, right_scale: int)
    requires
        0 <= right_scale < left_scale,
        decimal_order(left, left_scale, right, right_scale) == Order::Equal,
    ensures !reduced_form(left, left_scale),
{
    let less = ten_to((left_scale - right_scale - 1) as nat);
    assert(ten_to((left_scale - right_scale) as nat) == 10 * less);
    assert(right * (10 * less) == 10 * (right * less)) by (nonlinear_arith);
}

/// A router that files decimals by their reduced form finds every one that ties.
pub proof fn one_value_has_one_reduced_form(left: int, left_scale: int, right: int, right_scale: int)
    requires
        0 <= left_scale,
        0 <= right_scale,
        reduced_form(left, left_scale),
        reduced_form(right, right_scale),
        decimal_order(left, left_scale, right, right_scale) == Order::Equal,
    ensures left == right && left_scale == right_scale,
{
    if right_scale < left_scale {
        more_places_end_in_a_zero(left, left_scale, right, right_scale);
    } else if left_scale < right_scale {
        the_order_is_mirrored(left, left_scale, right, right_scale);
        more_places_end_in_a_zero(right, right_scale, left, left_scale);
    } else {
        assert((left_scale - right_scale) as nat == 0);
        assert(ten_to(0) == 1);
        assert(right * ten_to(0) == right) by (nonlinear_arith) requires ten_to(0) == 1;
    }
}

}
