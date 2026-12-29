use std::cmp::Ordering;

use vstd::prelude::*;

use crate::{
    alike::number,
    decimal_laws::one_value_has_one_reduced_form,
    decimal_order::decimal_order,
    filter::{Column, Keyset, OrderKey},
    keyset::{between, shorter},
    leaf,
    meaning::{beside_key, placed},
    model::Value,
    number_form::number_form,
    position::{Keys, Steps, beside, settled},
    truth::Order,
    value_laws::{the_order_of_values_is_mirrored, the_order_of_values_is_transitive},
    value_order::order,
};

verus! {

/// Two numbers that tie have one form, so a row finds the filter that names its number at another scale. Every other value
/// is its own form, and two that tie are one (`typed_value_order::a_tie_is_one_value`).
pub(crate) fn numbers_that_tie_have_one_form(a: Value, b: Value)
    requires number(a) is Some, number(b) is Some, order(a, b) == Ordering::Equal,
{
    let x = number_form(a);
    let y = number_form(b);
    proof {
        the_order_of_values_is_mirrored(a, x);
        the_order_of_values_is_transitive(x, a, b);
        the_order_of_values_is_transitive(x, b, y);
        let (m, n) = (number(x)->Some_0, number(y)->Some_0);
        assert(decimal_order(m.0, m.1, n.0, n.1) == Order::Equal);
        one_value_has_one_reduced_form(m.0, m.1, n.0, n.1);
    }
    assert(x == y);
}

pub(crate) open spec fn keys_of(order: Seq<OrderKey>) -> Keys<Value> {
    Keys {
        ord: |a: Value, b: Value| leaf::order(a, b),
        down: |i: int| 0 <= i < order.len() && order[i].descending,
        len: (order.len() + 1) as int,
    }
}

proof fn alike_steps_settle_alike(one: Steps, other: Steps, len: int)
    requires forall|i: int| 0 <= i < len ==> #[trigger] one(i) == other(i),
    ensures settled(one, len) == settled(other, len),
    decreases len,
{
    reveal(settled);
    if len > 0 {
        assert(one(len - 1) == other(len - 1));
        alike_steps_settle_alike(one, other, len - 1);
    }
}

/// The index compares the position of a row with a bound as the filter compares the row with it.
pub(crate) proof fn a_row_stands_where_its_position_does(
    order: Seq<OrderKey>, key: Keyset, row: spec_fn(Column) -> Value, position: Seq<Value>,
)
    requires
        position.len() == order.len() + 1, position[order.len() as int] == row(Column::Id),
        forall|i: int| 0 <= i < order.len() ==> #[trigger] position[i] == row(order[i].column),
    ensures placed(order, key, row) == between(keys_of(order), position, key.0@),
{
    let both = shorter((order.len() + 1) as int, key.0@.len() as int);
    let (one, other) = (beside_key(order, key.0@, row), beside(keys_of(order), position, key.0@));
    assert forall|i: int| 0 <= i < both implies #[trigger] one(i) == other(i) by {
        if i < order.len() { assert(position[i] == row(order[i].column)); }
    }
    alike_steps_settle_alike(one, other, both);
}

}
