//! The order of all typed values is lawful, whatever their kinds are, and the shipped comparison follows it.
//!
//! Left open: that the maps in a value were built by the order of their names (`well_kept`), which vstd lets no program state
//! of a map that came from code that Verus does not read. The order is lawful without it, and only the comparison asks for it.

use std::cmp::Ordering;

use crate::{
    alike::number, bytes_laws::{alike, one_meaning, the_bytes_of_a_value_end}, byte_order_keys::{three_byte_strings, two_byte_strings},
    index_value::value_key, model::Value, position::lawful, unkeyed_order::*, value_bytes::{Said, code, formed, means, sound},
    value_laws::{placed, reversed, the_order_of_values_is_mirrored, the_order_of_values_is_transitive},
    value_order::{compare_values, order, rank_of},
};
use vstd::prelude::*;

verus! {

proof fn two_by_their_bytes(a: Option<Seq<u8>>, b: Option<Seq<u8>>)
    ensures by_bytes(a, b) == reversed(by_bytes(b, a)),
{
    if let (Some(x), Some(y)) = (a, b) {
        two_byte_strings(x, y);
        two_byte_strings(y, x);
    }
}

proof fn three_by_their_bytes(a: Option<Seq<u8>>, b: Option<Seq<u8>>, c: Option<Seq<u8>>)
    requires by_bytes(a, b) != Ordering::Greater, by_bytes(b, c) != Ordering::Greater,
    ensures
        by_bytes(a, c) != Ordering::Greater,
        (by_bytes(a, c) == Ordering::Equal) == (by_bytes(a, b) == Ordering::Equal && by_bytes(b, c) == Ordering::Equal),
{
    if let (Some(x), Some(y), Some(z)) = (a, b, c) {
        two_byte_strings(x, y);
        two_byte_strings(y, z);
        if x != y && y != z { three_byte_strings(x, y, z); }
    }
}

/// The kinds that an index holds or that are numbers stand before the others, and two of one other kind go by their bytes.
proof fn a_kind_has_a_key_or_goes_by_its_bytes(a: Value, b: Value)
    ensures
        placed(a) == (rank_of(a) < 8),
        rank_of(a) == rank_of(b) && rank_of(a) >= 8 ==> order(a, b) == by_bytes(shown(a), shown(b)),
{
    if rank_of(a) >= 8 { assert(number(a) is None && value_key(a) is None); }
}

pub(crate) open spec fn of_values() -> spec_fn(Value, Value) -> Ordering { |a: Value, b: Value| order(a, b) }

proof fn two_values(a: Value, b: Value)
    ensures order(a, b) == reversed(order(b, a)),
{
    a_kind_has_a_key_or_goes_by_its_bytes(a, b);
    a_kind_has_a_key_or_goes_by_its_bytes(b, a);
    if rank_of(a) == rank_of(b) {
        if rank_of(a) < 8 { the_order_of_values_is_mirrored(a, b); } else { two_by_their_bytes(shown(a), shown(b)); }
    }
}

proof fn three_values(a: Value, b: Value, c: Value)
    requires order(a, b) != Ordering::Greater, order(b, c) != Ordering::Greater,
    ensures
        order(a, c) != Ordering::Greater,
        (order(a, c) == Ordering::Equal) == (order(a, b) == Ordering::Equal && order(b, c) == Ordering::Equal),
{
    a_kind_has_a_key_or_goes_by_its_bytes(a, b);
    a_kind_has_a_key_or_goes_by_its_bytes(b, c);
    a_kind_has_a_key_or_goes_by_its_bytes(a, c);
    a_kind_has_a_key_or_goes_by_its_bytes(c, a);
    if rank_of(a) == rank_of(b) && rank_of(b) == rank_of(c) {
        if rank_of(a) < 8 {
            the_order_of_values_is_transitive(a, b, c);
        } else {
            three_by_their_bytes(shown(a), shown(b), shown(c));
        }
    }
}

/// EVERY-VALUE-1. One order over the values of all kinds: mirrored, and transitive with its ties. It is the premise of the
/// order of positions and of every ordered listing.
pub(crate) proof fn every_value_has_its_place()
    ensures lawful(of_values()),
{
    let ord = of_values();
    assert forall|a: Value, b: Value| #[trigger] ord(a, b) == crate::page::reversed(ord(b, a)) by { two_values(a, b); }
    assert forall|a: Value, b: Value, c: Value| #[trigger] ord(a, b) != Ordering::Greater && #[trigger] ord(b, c) != Ordering::Greater
        implies ord(a, c) != Ordering::Greater
            && (ord(a, c) == Ordering::Equal) == (ord(a, b) == Ordering::Equal && ord(b, c) == Ordering::Equal) by {
        three_values(a, b, c);
    }
}

/// EVERY-VALUE-2. Two vectors, points, lists, structs or geometries that tie are written alike: nothing that is written of a
/// value tells them apart. It is asked where the first has bytes, as every value has that a memory holds.
fn a_tie_is_written_alike(one: &Value, other: &Value) -> (out: Ordering)
    requires well_kept(*one), well_kept(*other), rank_of(*one) >= 8, shown(*one) is Some,
    ensures out == Ordering::Equal ==> alike(*one, *other, true),
{
    let out = compare_values(one, other);
    proof {
        a_kind_has_a_key_or_goes_by_its_bytes(*one, *other);
        if out == Ordering::Equal {
            let (x, y) = (shown(*one)->Some_0, shown(*other)->Some_0);
            two_byte_strings(x, y);
            let p = choose|said: Said| #[trigger] means(said, *one, true) && formed(said);
            let q = choose|said: Said| #[trigger] means(said, *other, true) && formed(said);
            the_bytes_of_a_value_end(p, q, Seq::empty(), Seq::empty());
            one_meaning(p, *one, *other, true);
        }
    }
    out
}

}
