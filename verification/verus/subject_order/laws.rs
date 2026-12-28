//! The order under which the subject pages of a member are merged is an order of all positions.
//!
//! A position there holds an integer, byte strings and an id, and at most a null in their place. `compare_values` compares
//! two such values by their kind and then with `compare_scalars`, the comparison that is under contract here. A decimal and
//! an integer compare across scales by another function (`verification/verus/decimal_order`), and no such position has a
//! decimal.

use crate::field::{Key, Scalar, key, key_before, tag};
use crate::lex;
use crate::order::compare_scalars;
use crate::ordered_merge::{
    keyset::{self, between, comes_first, positions_are_ordered, shorter},
    page::reversed,
    position::{Keys, Steps, answers, beside, lawful},
};
use crate::page_merge::{First, less, orders};
use std::cmp::Ordering;
use vstd::prelude::*;

verus! {

pub open spec fn compared(a: Key, b: Key) -> Ordering {
    if a == b { Ordering::Equal } else if key_before(a, b) { Ordering::Less } else { Ordering::Greater }
}

pub open spec fn values() -> spec_fn(Key, Key) -> Ordering { |a: Key, b: Key| compared(a, b) }

/// Of two different values exactly one comes first.
proof fn one_of_two_values_comes_first(a: Key, b: Key)
    ensures key_before(a, b) == (a != b && !key_before(b, a)),
{
    match (a, b) {
        (Key::Utf8(x), Key::Utf8(y)) => { lex::order(x, y); }
        (Key::Binary(x), Key::Binary(y)) => { lex::order(x, y); }
        (Key::Id(x), Key::Id(y)) => { lex::order(x, y); }
        _ => {}
    }
}

proof fn three_values_are_a_chain(a: Key, b: Key, c: Key)
    requires key_before(a, b), key_before(b, c),
    ensures key_before(a, c),
{
    if tag(a) == tag(b) && tag(b) == tag(c) {
        match (a, b, c) {
            (Key::Utf8(x), Key::Utf8(y), Key::Utf8(z)) => { lex::transitive(x, y, z); }
            (Key::Binary(x), Key::Binary(y), Key::Binary(z)) => { lex::transitive(x, y, z); }
            (Key::Id(x), Key::Id(y), Key::Id(z)) => { lex::transitive(x, y, z); }
            _ => {}
        }
    }
}

/// The premise of `positions_are_ordered`, for the values that an ordered index holds.
proof fn values_are_ordered()
    ensures lawful(values()),
{
    let ord = values();
    assert forall|a: Key, b: Key| #[trigger] ord(a, b) == reversed(ord(b, a)) by {
        one_of_two_values_comes_first(a, b);
        one_of_two_values_comes_first(b, a);
    }
    assert forall|a: Key, b: Key, c: Key|
        #[trigger] ord(a, b) != Ordering::Greater && #[trigger] ord(b, c) != Ordering::Greater implies
        ord(a, c) != Ordering::Greater
        && (ord(a, c) == Ordering::Equal) == (ord(a, b) == Ordering::Equal && ord(b, c) == Ordering::Equal) by {
        if a != b && b != c {
            three_values_are_a_chain(a, b, c);
            one_of_two_values_comes_first(a, b);
        }
    }
}

/// The order of positions, for a position of any type `K` that shows its values.
pub(crate) open spec fn listing<K>(shown: spec_fn(K) -> Seq<Key>, keys: Keys<Key>) -> First<K> {
    |a: K, b: K| comes_first(keys, shown(a), shown(b))
}

/// The premise `orders` of `Part::merge` and `Part::moved_on` holds for the positions of the subject pages, whatever their
/// lengths and the directions of their keys.
proof fn the_subject_pages_have_one_order<K>(shown: spec_fn(K) -> Seq<Key>, keys: Keys<Key>)
    requires keys.ord == values(),
    ensures orders(listing(shown, keys)),
{
    values_are_ordered();
    positions_are_ordered(keys);
    let first = listing(shown, keys);
    assert forall|a: K, b: K| #[trigger] less(first, a, b) implies !less(first, b, a) by {
        assert(comes_first(keys, shown(a), shown(b)));
    }
    assert forall|a: K, b: K, c: K| #[trigger] less(first, a, b) && !#[trigger] less(first, c, b) implies less(first, a, c) by {
        assert(comes_first(keys, shown(a), shown(b)));
        assert(!comes_first(keys, shown(c), shown(b)));
    }
}

pub open spec fn shown(position: Seq<Scalar<'_>>) -> Seq<Key> { position.map_values(|scalar: Scalar<'_>| key(scalar)) }

pub(crate) open spec fn directions(down: Seq<bool>) -> Keys<Key> {
    Keys { ord: values(), down: |i: int| i < down.len() && down[i], len: down.len() as int }
}

}

/// What `Keyset::compare` runs for two such positions answers with that order.
#[verus_spec(out => ensures out == between(directions(down@), shown(left@), shown(right@)))]
fn two_positions_compare_by_their_values(left: &[Scalar<'_>], right: &[Scalar<'_>], down: &[bool]) -> Ordering {
    proof_decl! {
        let ghost steps: Steps = beside(directions(down@), shown(left@), shown(right@));
    }
    let step = {
        #[verus_spec(said =>
            requires at < left@.len(), at < right@.len(),
            ensures said == steps(at as int),
        )]
        |at: usize| -> (Ordering, bool) {
            let order = compare_scalars(left[at], right[at]);
            proof! {
                one_of_two_values_comes_first(key(left@[at as int]), key(right@[at as int]));
                assert(shown(left@)[at as int] == key(left@[at as int]));
                assert(shown(right@)[at as int] == key(right@[at as int]));
            }
            (order, at < down.len() && down[at])
        }
    };
    proof! { assert(answers(step, shorter(left@.len() as int, right@.len() as int), steps)); }
    let out = keyset::compare(left.len(), right.len(), step);
    out
}
