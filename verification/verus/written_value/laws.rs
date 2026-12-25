//! The values that a live view holds have a lawful order, so its ordered maps answer for them, whatever their types are.

use std::{cmp::Ordering, collections::BTreeMap};

use crate::{
    bags::{adjust, all_held, copies}, bytes_laws::the_bytes_of_a_value_end, comparison::{comparison, same},
    group_key::said_of, group_laws::{one_group_is_said_once, same_group}, lookup::stands, model::Value,
    value_bytes::{Said, code, sound}, value_laws::{a_tie_is_one_value, placed, reversed, stored_bytes_sort_as_values},
    value_order::rank_of, written_laws::{the_written_order_is_mirrored, the_written_order_is_transitive},
    written_order::is_ordered, written_value::*,
};
use vstd::{
    laws_cmp::{obeys_cmp, obeys_cmp_ord, obeys_cmp_partial_ord, obeys_partial_cmp_spec_properties},
    laws_eq::{obeys_eq, obeys_eq_spec_properties},
    prelude::*,
    std_specs::{btree::*, cmp::{OrdSpec, PartialEqSpec, PartialOrdSpec}},
};

verus! {

/// The kinds that have an order come before those that have none, and the laws of the written order speak of just those.
proof fn a_kind_has_an_order_or_not(value: Value)
    ensures is_ordered(value) == (rank_of(value) < 8), is_ordered(value) == placed(value),
{
}

proof fn two_values(a: Value, b: Value)
    ensures held_order(a, b) == reversed(held_order(b, a)),
{
    a_kind_has_an_order_or_not(a);
    a_kind_has_an_order_or_not(b);
    if is_ordered(a) && is_ordered(b) { the_written_order_is_mirrored(a, b); }
}

/// Two values of which only one has an order stand by their kinds, as two of different kinds do.
proof fn an_order_comes_first(a: Value, b: Value)
    requires is_ordered(a) != is_ordered(b),
    ensures held_order(a, b) == if is_ordered(a) { Ordering::Less } else { Ordering::Greater },
{
    a_kind_has_an_order_or_not(a);
    a_kind_has_an_order_or_not(b);
}

proof fn three_values(a: Value, b: Value, c: Value)
    requires held_order(a, b) != Ordering::Greater, held_order(b, c) != Ordering::Greater,
    ensures
        held_order(a, c) != Ordering::Greater,
        (held_order(a, c) == Ordering::Equal) == (held_order(a, b) == Ordering::Equal && held_order(b, c) == Ordering::Equal),
{
    a_kind_has_an_order_or_not(a);
    a_kind_has_an_order_or_not(b);
    a_kind_has_an_order_or_not(c);
    if is_ordered(a) != is_ordered(b) { an_order_comes_first(a, b); }
    if is_ordered(b) != is_ordered(c) { an_order_comes_first(b, c); }
    if is_ordered(a) != is_ordered(c) { an_order_comes_first(a, c); }
    if is_ordered(a) && is_ordered(b) && is_ordered(c) { the_written_order_is_transitive(a, b, c); }
}

/// WRITTEN-VALUE-1. The order of the values that a live view holds is total, transitive and one with their equality. An
/// ordered map asks for this.
pub proof fn written_values_are_ordered()
    ensures obeys_cmp::<WrittenValue>(), obeys_cmp::<&WrittenValue>(),
{
    assert(obeys_eq_spec_properties::<WrittenValue>()) by {
        reveal(obeys_eq_spec_properties);
        assert forall|x: WrittenValue, y: WrittenValue| #[trigger] x.eq_spec(&y) <==> y.eq_spec(&x) by {
            two_values(x.value(), y.value());
        }
        assert forall|x: WrittenValue, y: WrittenValue, z: WrittenValue| x.eq_spec(&y) && #[trigger] y.eq_spec(&z)
            implies #[trigger] x.eq_spec(&z) by {
            three_values(x.value(), y.value(), z.value());
        }
    }
    assert(obeys_eq::<WrittenValue>());
    assert forall|x: WrittenValue, y: WrittenValue| #[trigger] x.partial_cmp_spec(&y) == Some(Ordering::Less)
        <==> y.partial_cmp_spec(&x) == Some(Ordering::Greater) by {
        two_values(x.value(), y.value());
    }
    assert forall|x: WrittenValue, y: WrittenValue, z: WrittenValue|
        x.partial_cmp_spec(&y) == Some(Ordering::Less) && #[trigger] y.partial_cmp_spec(&z) == Some(Ordering::Less)
        implies #[trigger] x.partial_cmp_spec(&z) == Some(Ordering::Less) by {
        three_values(x.value(), y.value(), z.value());
    }
    assert forall|x: WrittenValue, y: WrittenValue, z: WrittenValue|
        x.partial_cmp_spec(&y) == Some(Ordering::Greater) && #[trigger] y.partial_cmp_spec(&z) == Some(Ordering::Greater)
        implies #[trigger] x.partial_cmp_spec(&z) == Some(Ordering::Greater) by {
        two_values(x.value(), y.value());
        two_values(y.value(), z.value());
        two_values(x.value(), z.value());
        three_values(z.value(), y.value(), x.value());
    }
    assert(obeys_partial_cmp_spec_properties::<WrittenValue>()) by { reveal(obeys_partial_cmp_spec_properties); }
    assert(obeys_cmp_partial_ord::<WrittenValue>()) by { reveal(obeys_cmp_partial_ord); }
    assert(obeys_cmp_ord::<WrittenValue>()) by { reveal(obeys_cmp_ord); }
    broadcast use vstd::laws_cmp::lemma_ref_obeys_cmp_spec;
}

/// WRITTEN-VALUE-2. Two values have one entry in a distinct count exactly where a group holds them together, whatever their
/// types are.
fn a_distinct_value_has_one_entry(one: &Value, other: &Value) -> (out: Option<bool>)
    requires sound(*one), sound(*other),
    ensures out matches Some(tie) ==> tie == same_group(*one, *other),
{
    let left = WrittenValue::distinct(one)?;
    let right = WrittenValue::distinct(other)?;
    proof {
        let (a, b) = (left.value(), right.value());
        let (x, y) = (a->Binary_0@, b->Binary_0@);
        let p = choose|p: Said| #[trigger] said_of(p, *one) && x == code(p);
        let q = choose|q: Said| #[trigger] said_of(q, *other) && y == code(q);
        one_group_is_said_once(p, q, *one, *other);
        if x == y { the_bytes_of_a_value_end(p, q, Seq::empty(), Seq::empty()); }
        stored_bytes_sort_as_values(a, b, Seq::empty(), Seq::empty(), Seq::empty());
        if held_order(a, b) == Ordering::Equal { a_tie_is_one_value(a, b); }
    }
    Some(matches!(left.cmp(&right), Ordering::Equal))
}

/// WRITTEN-VALUE-3. The bags of a live view ask for a lawful order, and the values that ship have one: a bag that begins empty
/// and takes one value holds its copies.
fn a_live_view_holds_its_values_soundly(value: WrittenValue, delta: i64) -> (out: BTreeMap<WrittenValue, i64>)
    requires delta > 0,
    ensures stands(&out), all_held(out@), copies(out@, value) == delta,
{
    let ghost given = value;
    let mut out: BTreeMap<WrittenValue, i64> = BTreeMap::new();
    proof {
        written_values_are_ordered();
        comparison::<WrittenValue>();
        assert(stands(&out));
        assert(all_held(out@));
        assert(copies(out@, given) == 0);
        assert(same(given, given));
    }
    let taken = adjust(&mut out, value, delta);
    assert(taken is Ok);
    out
}

}
