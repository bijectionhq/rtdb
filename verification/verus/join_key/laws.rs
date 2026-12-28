use std::cmp::Ordering;

use crate::{
    join_key::*, keyset::{a_chained_position, a_mirrored_position}, model::Value, page::reversed,
    position::lawful, seek::term::ordered, value_laws,
    value_order::rank_of,
};
use vstd::{
    laws_cmp::{obeys_cmp, obeys_cmp_ord, obeys_cmp_partial_ord, obeys_partial_cmp_spec_properties},
    laws_eq::{obeys_eq, obeys_eq_spec_properties},
    prelude::*,
    std_specs::cmp::{OrdSpec, PartialEqSpec, PartialOrdSpec},
};

verus! {

/// Values of different kinds stand by their kinds, and two of a kind without an order tie.
proof fn kinds_come_first(a: Value, b: Value)
    ensures
        rank_of(a) != rank_of(b) ==> value_order(a, b) == ordered(rank_of(a), rank_of(b)),
        rank_of(a) == rank_of(b) ==> placed(a) == placed(b),
        rank_of(a) == rank_of(b) && !placed(a) ==> value_order(a, b) == Ordering::Equal,
        placed(a) == value_laws::placed(a),
{
}

pub(crate) proof fn two_values(a: Value, b: Value)
    ensures value_order(a, b) == reversed(value_order(b, a)),
{
    kinds_come_first(a, b);
    kinds_come_first(b, a);
    if placed(a) && placed(b) { value_laws::the_order_of_values_is_mirrored(a, b); }
}

pub(crate) proof fn three_values(a: Value, b: Value, c: Value)
    requires value_order(a, b) != Ordering::Greater, value_order(b, c) != Ordering::Greater,
    ensures
        value_order(a, c) != Ordering::Greater,
        (value_order(a, c) == Ordering::Equal) == (value_order(a, b) == Ordering::Equal && value_order(b, c) == Ordering::Equal),
{
    kinds_come_first(a, b);
    kinds_come_first(b, c);
    kinds_come_first(a, c);
    kinds_come_first(c, a);
    if placed(a) && placed(b) && placed(c) { value_laws::the_order_of_values_is_transitive(a, b, c); }
}

pub(crate) proof fn values_are_ordered()
    ensures lawful(in_order().ord),
{
    let ord = in_order().ord;
    assert forall|a: Value, b: Value| #[trigger] ord(a, b) == reversed(ord(b, a)) by { two_values(a, b); }
    assert forall|a: Value, b: Value, c: Value|
        #[trigger] ord(a, b) != Ordering::Greater && #[trigger] ord(b, c) != Ordering::Greater implies
            ord(a, c) != Ordering::Greater
            && (ord(a, c) == Ordering::Equal) == (ord(a, b) == Ordering::Equal && ord(b, c) == Ordering::Equal) by {
        three_values(a, b, c);
    }
}

proof fn two_keys(a: OrderedKey, b: OrderedKey)
    ensures key_order(a, b) == reversed(key_order(b, a)),
{
    values_are_ordered();
    parts_order_is(a.parts(), b.parts());
    parts_order_is(b.parts(), a.parts());
    a_mirrored_position(in_order(), a.parts(), b.parts());
}

proof fn three_keys(a: OrderedKey, b: OrderedKey, c: OrderedKey)
    requires key_order(a, b) != Ordering::Less, key_order(b, c) != Ordering::Less,
    ensures
        key_order(a, c) != Ordering::Less,
        (key_order(a, c) == Ordering::Equal) == (key_order(a, b) == Ordering::Equal && key_order(b, c) == Ordering::Equal),
{
    values_are_ordered();
    parts_order_is(a.parts(), b.parts());
    parts_order_is(b.parts(), c.parts());
    parts_order_is(a.parts(), c.parts());
    a_chained_position(in_order(), a.parts(), b.parts(), c.parts());
}

pub proof fn keys_are_ordered()
    ensures obeys_cmp::<OrderedKey>(), obeys_cmp::<&OrderedKey>(),
{
    reveal(obeys_eq_spec_properties);
    reveal(obeys_partial_cmp_spec_properties);
    reveal(obeys_cmp_partial_ord);
    reveal(obeys_cmp_ord);
    assert forall|x: OrderedKey, y: OrderedKey| #[trigger] x.eq_spec(&y) <==> y.eq_spec(&x) by { two_keys(x, y); }
    assert forall|x: OrderedKey, y: OrderedKey, z: OrderedKey| x.eq_spec(&y) && #[trigger] y.eq_spec(&z)
        implies #[trigger] x.eq_spec(&z) by {
        three_keys(x, y, z);
    }
    assert(obeys_eq_spec_properties::<OrderedKey>());
    assert(obeys_eq::<OrderedKey>());
    assert forall|x: OrderedKey, y: OrderedKey| #[trigger] x.partial_cmp_spec(&y) == Some(Ordering::Less)
        <==> y.partial_cmp_spec(&x) == Some(Ordering::Greater) by {
        two_keys(x, y);
    }
    assert forall|x: OrderedKey, y: OrderedKey, z: OrderedKey|
        x.partial_cmp_spec(&y) == Some(Ordering::Less) && #[trigger] y.partial_cmp_spec(&z) == Some(Ordering::Less)
        implies #[trigger] x.partial_cmp_spec(&z) == Some(Ordering::Less) by {
        two_keys(x, y);
        two_keys(y, z);
        two_keys(x, z);
        three_keys(z, y, x);
    }
    assert forall|x: OrderedKey, y: OrderedKey, z: OrderedKey|
        x.partial_cmp_spec(&y) == Some(Ordering::Greater) && #[trigger] y.partial_cmp_spec(&z) == Some(Ordering::Greater)
        implies #[trigger] x.partial_cmp_spec(&z) == Some(Ordering::Greater) by {
        three_keys(x, y, z);
    }
    assert(obeys_partial_cmp_spec_properties::<OrderedKey>());
    assert(obeys_cmp_partial_ord::<OrderedKey>());
    assert(obeys_cmp_ord::<OrderedKey>());
    broadcast use vstd::laws_cmp::lemma_ref_obeys_cmp_spec;
    assert(obeys_cmp::<&OrderedKey>());
}
}
