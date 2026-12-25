//! The key of a joined row: one rule for a live join and a fresh one, and a lawful order.

use std::{cmp::Ordering, collections::BTreeMap};

use crate::{
    comparison::{comparison, same}, keyed_bags::{copies_at, sound, take}, lookup::stands, shown::{Shown, shown_are_ordered},
    join_key::*, join_runs::JoinStrategy, keyset::{a_chained_position, a_mirrored_position}, model::Value, page::reversed,
    position::lawful, run_laws::{every_way_gives_the_join, joined}, seek::term::ordered, value_laws,
    value_order::rank_of,
};
use vstd::{
    laws_cmp::{obeys_cmp, obeys_cmp_ord, obeys_cmp_partial_ord, obeys_partial_cmp_spec_properties},
    laws_eq::{obeys_eq, obeys_eq_spec_properties},
    prelude::*,
    std_specs::{btree::*, cmp::{OrdSpec, PartialEqSpec, PartialOrdSpec}},
};

verus! {

spec fn some_fault<E>(parts: Seq<Result<Value, E>>, count: int) -> bool {
    exists|at: int| 0 <= at < count && fault_at(#[trigger] parts[at], at) is Some
}

proof fn the_first_fault_is_found<E>(parts: Seq<Result<Value, E>>, count: int)
    requires 0 <= count <= parts.len(),
    ensures first_fault(parts, count) is Some == some_fault(parts, count),
    decreases count,
{
    if count > 0 {
        the_first_fault_is_found(parts, count - 1);
        if some_fault(parts, count) {
            let at = choose|at: int| 0 <= at < count && fault_at(#[trigger] parts[at], at) is Some;
            if at < count - 1 { assert(some_fault(parts, count - 1)); }
        }
        if fault_at(parts[count - 1], count - 1) is Some { assert(some_fault(parts, count)); }
    }
}

/// JOIN-KEY-1. Whether a row fails its join depends on no order of the components. Under standard equality a NULL among them
/// always wins, before the failure or behind it, and the row joins nothing.
proof fn null_wins_wherever_it_stands<E>(parts: Seq<Result<Value, E>>)
    requires 0 < parts.len() <= MAX_JOIN_KEYS,
    ensures
        said(parts, KeyEquality::Standard) is Err == (!holds_null(parts) && some_fault(parts, parts.len() as int)),
        said(parts, KeyEquality::Standard) == Ok::<Option<Seq<Value>>, KeyFault<E>>(None) <==> holds_null(parts),
        said(parts, KeyEquality::Exact) is Err == some_fault(parts, parts.len() as int),
        said(parts, KeyEquality::Exact) != Ok::<Option<Seq<Value>>, KeyFault<E>>(None),
{
    the_first_fault_is_found(parts, parts.len() as int);
}

/// JOIN-KEY-2. A live join and a fresh one, which compute the same components, give a row the same key or both fail.
fn a_live_key_is_a_fresh_key<E>(live: Vec<Result<Value, E>>, fresh: Vec<Result<Value, E>>, equality: KeyEquality)
    -> (out: (Result<Option<JoinKey>, KeyFault<E>>, Result<Option<JoinKey>, KeyFault<E>>))
    requires live@ == fresh@,
    ensures
        out.0 is Err == out.1 is Err,
        out.0 matches Ok(one) ==> out.1 matches Ok(other) && one is Some == other is Some
            && (one is Some ==> one->Some_0.parts() == other->Some_0.parts()),
{
    (of_row(live, equality), of_row(fresh, equality))
}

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

proof fn two_keys(a: JoinKey, b: JoinKey)
    ensures key_order(a, b) == reversed(key_order(b, a)),
{
    values_are_ordered();
    parts_order_is(a.parts(), b.parts());
    parts_order_is(b.parts(), a.parts());
    a_mirrored_position(in_order(), a.parts(), b.parts());
}

proof fn three_keys(a: JoinKey, b: JoinKey, c: JoinKey)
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

/// JOIN-KEY-3. The order of keys is total, transitive and one with their equality. The proofs over the ways to join ask for
/// this, and an ordered map does.
pub proof fn keys_are_ordered()
    ensures obeys_cmp::<JoinKey>(), obeys_cmp::<&JoinKey>(),
{
    reveal(obeys_eq_spec_properties);
    reveal(obeys_partial_cmp_spec_properties);
    reveal(obeys_cmp_partial_ord);
    reveal(obeys_cmp_ord);
    assert forall|x: JoinKey, y: JoinKey| #[trigger] x.eq_spec(&y) <==> y.eq_spec(&x) by { two_keys(x, y); }
    assert forall|x: JoinKey, y: JoinKey, z: JoinKey| x.eq_spec(&y) && #[trigger] y.eq_spec(&z)
        implies #[trigger] x.eq_spec(&z) by {
        three_keys(x, y, z);
    }
    assert(obeys_eq_spec_properties::<JoinKey>());
    assert(obeys_eq::<JoinKey>());
    assert forall|x: JoinKey, y: JoinKey| #[trigger] x.partial_cmp_spec(&y) == Some(Ordering::Less)
        <==> y.partial_cmp_spec(&x) == Some(Ordering::Greater) by {
        two_keys(x, y);
    }
    assert forall|x: JoinKey, y: JoinKey, z: JoinKey|
        x.partial_cmp_spec(&y) == Some(Ordering::Less) && #[trigger] y.partial_cmp_spec(&z) == Some(Ordering::Less)
        implies #[trigger] x.partial_cmp_spec(&z) == Some(Ordering::Less) by {
        two_keys(x, y);
        two_keys(y, z);
        two_keys(x, z);
        three_keys(z, y, x);
    }
    assert forall|x: JoinKey, y: JoinKey, z: JoinKey|
        x.partial_cmp_spec(&y) == Some(Ordering::Greater) && #[trigger] y.partial_cmp_spec(&z) == Some(Ordering::Greater)
        implies #[trigger] x.partial_cmp_spec(&z) == Some(Ordering::Greater) by {
        three_keys(x, y, z);
    }
    assert(obeys_partial_cmp_spec_properties::<JoinKey>());
    assert(obeys_cmp_partial_ord::<JoinKey>());
    assert(obeys_cmp_ord::<JoinKey>());
    broadcast use vstd::laws_cmp::lemma_ref_obeys_cmp_spec;
    assert(obeys_cmp::<&JoinKey>());
}

/// JOIN-KEY-4. By the keys of a query each way to join gives the join, with no premise left.
fn every_way_joins_by_keys(
    left: &Vec<Option<JoinKey>>, right: &Vec<Option<JoinKey>>, wanted: JoinStrategy, reached: usize,
) -> (out: Vec<(usize, usize)>)
    ensures out@ == joined(left@, right@),
{
    proof { keys_are_ordered(); }
    every_way_gives_the_join(left, right, wanted, reached)
}

/// JOIN-KEY-5. The sides of a live join ask for lawful orders, and the keys and tuples that ship have them: a side that begins
/// empty and takes one tuple holds its copies under its key.
fn a_live_join_holds_its_rows_soundly<T>(key: JoinKey, row: Shown<T>, delta: i64) -> (out: BTreeMap<JoinKey, BTreeMap<Shown<T>, i64>>)
    requires delta > 0,
    ensures sound(&out), copies_at(out@, key, row) == delta,
{
    let ghost (given, wanted) = (key, row);
    let mut out: BTreeMap<JoinKey, BTreeMap<Shown<T>, i64>> = BTreeMap::new();
    proof {
        keys_are_ordered();
        shown_are_ordered::<T>();
        comparison::<JoinKey>();
        comparison::<Shown<T>>();
        assert(stands(&out));
        assert(sound(&out));
        assert(copies_at(out@, given, wanted) == 0);
        assert(same(given, given) && same(wanted, wanted));
    }
    let taken = take(&mut out, key, row, delta);
    assert(taken is Ok);
    out
}

}
