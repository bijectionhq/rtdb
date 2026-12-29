// Two keys of one query are found under the same bytes exactly where they are one group.

use std::cmp::Ordering;

use crate::{
    alike::number,
    bytes_laws::{alike, one_meaning, one_writing, the_bytes_of_a_value_end, values_end},
    decimal_laws::one_value_has_one_reduced_form,
    decimal_order::decimal_order,
    group_key::*,
    model::Value,
    truth::Order,
    value_bytes::*,
    value_laws::{the_order_of_values_is_mirrored, the_order_of_values_is_transitive},
    value_order::order,
};
use vstd::prelude::*;

verus! {

/// Whether two values stand in one group: two exact numbers where they are one number, whatever their scales, and other
/// values where nothing tells them apart but which NaN they hold.
pub(crate) open spec fn same_group(x: Value, y: Value) -> bool {
    if number(x) is Some && number(y) is Some { order(x, y) == Ordering::Equal } else { alike(x, y, true) }
}

/// Two forms of numbers that tie are one form.
proof fn one_form(x: Value, y: Value, fx: Value, fy: Value)
    requires number(x) is Some, number(y) is Some, is_shown_as(fx, x), is_shown_as(fy, y),
    ensures (fx == fy) == (order(x, y) == Ordering::Equal),
{
    the_order_of_values_is_mirrored(x, fx);
    the_order_of_values_is_mirrored(y, fy);
    if order(x, y) == Ordering::Equal {
        the_order_of_values_is_transitive(fx, x, y);
        the_order_of_values_is_transitive(fx, y, fy);
        let (m, n) = (number(fx)->Some_0, number(fy)->Some_0);
        assert(decimal_order(m.0, m.1, n.0, n.1) == Order::Equal);
        one_value_has_one_reduced_form(m.0, m.1, n.0, n.1);
        assert(fx == fy);
    }
    if fx == fy { the_order_of_values_is_transitive(x, fx, y); }
}

/// GROUP-KEY-1. The bytes of a value say the same of two values exactly where they stand in one group.
pub(crate) proof fn one_group_is_said_once(p: Said, q: Said, x: Value, y: Value)
    requires said_of(p, x), said_of(q, y), sound(x), sound(y),
    ensures (p == q) == same_group(x, y),
{
    hide(order);
    let fx = choose|form: Value| #[trigger] is_shown_as(form, x) && means(p, form, true);
    let fy = choose|form: Value| #[trigger] is_shown_as(form, y) && means(q, form, true);
    if number(x) is Some && number(y) is Some {
        one_form(x, y, fx, fy);
        if p == q { one_meaning(p, fx, fy, true); assert(fx == fy); }
        if fx == fy { assert(alike(fx, fy, true)); one_writing(p, q, fx, fy, true); }
    } else {
        if p == q { one_meaning(p, fx, fy, true); assert(alike(x, y, true)); }
        if alike(x, y, true) { one_writing(p, q, fx, fy, true); }
    }
}

/// GROUP-KEY-2. Two keys of one query are the same bytes exactly where each column stands in one group.
pub(crate) fn equal_keys_are_one_group<F: Fn(Value) -> Value, G: Fn(Value) -> Value>(
    one: Vec<Value>, other: Vec<Value>, show_left: F, show_right: G,
) -> (out: Option<(GroupKey, GroupKey)>)
    requires
        all_sound(one@), all_sound(other@), one.len() == other.len(),
        forall|v: Value| #[trigger] show_left.requires((v,)),
        forall|v: Value| #[trigger] show_right.requires((v,)),
    ensures out matches Some((left, right)) ==>
        ((left.name() == right.name()) <==> forall|i: int| 0 <= i < one.len() ==> same_group(#[trigger] one@[i], other@[i])),
{
    let ghost (xs, ys) = (one@, other@);
    let left = group_key_with(one, show_left)?;
    let right = group_key_with(other, show_right)?;
    proof {
        let p = choose|p: Seq<Said>| #[trigger] all_said_of(p, xs) && left.name() == list_code(p, p.len());
        let q = choose|q: Seq<Said>| #[trigger] all_said_of(q, ys) && right.name() == list_code(q, q.len());
        assert forall|i: int| 0 <= i < xs.len() implies (p[i] == q[i]) == same_group(#[trigger] xs[i], ys[i]) by {
            assert(said_of(p[i], xs[i]) && said_of(q[i], ys[i]));
            one_group_is_said_once(p[i], q[i], xs[i], ys[i]);
        }
        if left.name() == right.name() {
            assert forall|i: int| 0 <= i < p.len() implies formed(#[trigger] p[i]) by { assert(said_of(p[i], xs[i])); }
            assert forall|i: int| 0 <= i < q.len() implies formed(#[trigger] q[i]) by { assert(said_of(q[i], ys[i])); }
            values_end(p, q, p.len(), Seq::empty(), Seq::empty());
        }
        if forall|i: int| 0 <= i < xs.len() ==> same_group(#[trigger] xs[i], ys[i]) {
            assert forall|i: int| 0 <= i < p.len() implies p[i] == q[i] by { assert(same_group(xs[i], ys[i])); }
            assert(p =~= q);
        }
    }
    Some((left, right))
}

/// GROUP-KEY-3. A distinct count takes two values for one exactly where a group does.
pub(crate) fn a_distinct_value_is_counted_once(one: &Value, other: &Value) -> (out: Option<bool>)
    requires sound(*one), sound(*other),
    ensures out matches Some(same) ==> same == same_group(*one, *other),
{
    let left = distinct_bytes(one)?;
    let right = distinct_bytes(other)?;
    proof {
        let p = choose|p: Said| #[trigger] said_of(p, *one) && left@ == code(p);
        let q = choose|q: Said| #[trigger] said_of(q, *other) && right@ == code(q);
        one_group_is_said_once(p, q, *one, *other);
        if left@ == right@ { the_bytes_of_a_value_end(p, q, Seq::empty(), Seq::empty()); }
    }
    Some(matches!(crate::lex::compare(left.as_slice(), right.as_slice()), Ordering::Equal))
}

}
