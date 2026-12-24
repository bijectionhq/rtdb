//! The canonical order of typed values is one total order over the exact numbers and every kind that an ordered index holds,
//! and the stored keys sort in it.

use std::cmp::Ordering;

use crate::alike::{compared, number, one_key_comes_first, settled, told};
use crate::decimal_laws::{the_order_is_mirrored, the_order_is_transitive};
use crate::decimal_order::decimal_order;
use crate::field::{Key, code, key_before, keys_split, split_extends, tag};
use crate::index_value::{float_word, value_key};
use crate::lex;
use crate::model::Value;
use crate::value::key_with;
use crate::value_order::{compare_values, order, rank_of};
use vstd::prelude::*;

verus! {

/// A value whose order the laws speak of: every kind but vectors, points, lists, structs and geometries.
pub open spec fn placed(value: Value) -> bool { number(value) is Some || value_key(value) is Some }

pub open spec fn reversed(order: Ordering) -> Ordering {
    match order {
        Ordering::Less => Ordering::Greater,
        Ordering::Equal => Ordering::Equal,
        Ordering::Greater => Ordering::Less,
    }
}

proof fn three_keys_are_a_chain(a: Key, b: Key, c: Key)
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

/// Within one rank both values are numbers, or both have a key.
proof fn one_rank_has_one_comparison(a: Value, b: Value)
    requires placed(a), placed(b), rank_of(a) == rank_of(b),
    ensures
        (number(a) is Some) == (number(b) is Some),
        number(a) is None ==> value_key(a) is Some && value_key(b) is Some && order(a, b) == compared(value_key(a)->Some_0, value_key(b)->Some_0),
        number(a) is Some ==> order(a, b)
            == told(decimal_order(number(a)->Some_0.0, number(a)->Some_0.1, number(b)->Some_0.0, number(b)->Some_0.1)),
{
}

// LAW: the order is mirrored, so a value ties with itself and one of two others comes first.
pub proof fn the_order_of_values_is_mirrored(a: Value, b: Value)
    requires placed(a), placed(b),
    ensures order(a, b) == reversed(order(b, a)),
{
    if rank_of(a) == rank_of(b) {
        one_rank_has_one_comparison(a, b);
        one_rank_has_one_comparison(b, a);
        match (number(a), number(b)) {
            (Some(x), Some(y)) => { the_order_is_mirrored(x.0, x.1, y.0, y.1); }
            _ => {
                one_key_comes_first(value_key(a)->Some_0, value_key(b)->Some_0);
                one_key_comes_first(value_key(b)->Some_0, value_key(a)->Some_0);
            }
        }
    }
}

// LAW: the order is transitive, also over integers and decimals of different scales, and a tie carries over.
pub proof fn the_order_of_values_is_transitive(a: Value, b: Value, c: Value)
    requires
        placed(a), placed(b), placed(c),
        order(a, b) != Ordering::Greater, order(b, c) != Ordering::Greater,
    ensures
        order(a, c) != Ordering::Greater,
        (order(a, c) == Ordering::Equal) == (order(a, b) == Ordering::Equal && order(b, c) == Ordering::Equal),
{
    if rank_of(a) == rank_of(b) && rank_of(b) == rank_of(c) {
        one_rank_has_one_comparison(a, b);
        one_rank_has_one_comparison(b, c);
        one_rank_has_one_comparison(a, c);
        match (number(a), number(b), number(c)) {
            (Some(x), Some(y), Some(z)) => { the_order_is_transitive(x.0, x.1, y.0, y.1, z.0, z.1); }
            _ => {
                let (x, y, z) = (value_key(a)->Some_0, value_key(b)->Some_0, value_key(c)->Some_0);
                if x != y && y != z {
                    three_keys_are_a_chain(x, y, z);
                    one_key_comes_first(x, y);
                    one_key_comes_first(y, z);
                    one_key_comes_first(x, z);
                }
            }
        }
    }
}

// LAW: a tie is one value. Two ids tie only where their bytes are the same, which `alike_ties` of the area `filter_meaning`
// takes as given, and a value without a number ties only with a value of the same key.
pub proof fn a_tie_is_one_value(a: Value, b: Value)
    requires placed(a), placed(b), order(a, b) == Ordering::Equal,
    ensures
        rank_of(a) == rank_of(b),
        number(a) is None ==> value_key(a) == value_key(b),
        a matches Value::Id(x) ==> (b matches Value::Id(y) ==> x@ == y@),
{
    one_rank_has_one_comparison(a, b);
}

/// Two values that an index holds, of one kind or of two, compare as their keys.
proof fn two_values_compare_as_their_keys(a: Value, b: Value)
    requires value_key(a) is Some, value_key(b) is Some,
    ensures order(a, b) == compared(value_key(a)->Some_0, value_key(b)->Some_0),
{
    let (x, y) = (value_key(a)->Some_0, value_key(b)->Some_0);
    if rank_of(a) != rank_of(b) {
        assert((rank_of(a) < rank_of(b)) == (tag(x) < tag(y)));
        assert(tag(x) != tag(y));
    } else if let (Value::Int64(m), Value::Int64(n)) = (a, b) {
        crate::alike::integers_are_decimals(m, n);
    }
}

// LAW: the stored bytes of two values sort as the values do, whatever stands before both and behind each.
pub proof fn stored_bytes_sort_as_values(a: Value, b: Value, prefix: Seq<u8>, x: Seq<u8>, y: Seq<u8>)
    requires value_key(a) is Some, value_key(b) is Some,
    ensures ({
        let left = prefix + code(value_key(a)->Some_0) + x;
        let right = prefix + code(value_key(b)->Some_0) + y;
        &&& (order(a, b) == Ordering::Less ==> lex::before(left, right))
        &&& (order(a, b) == Ordering::Greater ==> lex::before(right, left))
        &&& (order(a, b) == Ordering::Equal) == (code(value_key(a)->Some_0) == code(value_key(b)->Some_0))
    }),
{
    two_values_compare_as_their_keys(a, b);
    let (left, right) = (value_key(a)->Some_0, value_key(b)->Some_0);
    if left != right {
        let i = keys_split(left, right);
        split_extends(prefix, code(left), x, code(right), y, i, key_before(left, right));
        assert(code(left)[i] != code(right)[i]);
    }
}

// LAW: what a reader compares by is the order that the index is walked in.
fn a_reader_compares_as_the_index_sorts(a: &Value, b: &Value)
    requires value_key(*a) is Some, value_key(*b) is Some,
{
    let out = compare_values(a, b);
    proof { stored_bytes_sort_as_values(*a, *b, Seq::empty(), Seq::empty(), Seq::empty()); }
    let (left, right) = (a.ordered_scalar(), b.ordered_scalar());
    assert(left is Some && right is Some);
    assert((out == Ordering::Equal) == (code(crate::field::key(left->Some_0)) == code(crate::field::key(right->Some_0))));
}

// LAW: a value has one key, whether an index reads it from its row or a query names it.
fn a_row_and_a_query_name_one_key(value: &Value) {
    let (read, named) = (value.field(), value.ordered_scalar());
    assert(key_with(read, float_word(*value)) == (match named {
        Some(scalar) => Some(crate::field::key(scalar)),
        None => None::<Key>,
    }));
}

// LAW: every NaN is one value, above every other float, and the two zeros are two values with nothing between them.
proof fn the_odd_floats_have_one_place(nan: u64, other: u64)
    requires crate::float_bits::nan(nan),
    ensures ({
        let float = |bits: u64| Value::Float64(crate::model::F64(bits));
        &&& order(float(nan), float(other)) == (if crate::float_bits::nan(other) { Ordering::Equal } else { Ordering::Greater })
        &&& order(float(0x8000_0000_0000_0000), float(0)) == Ordering::Less
        &&& (order(float(other), float(0x8000_0000_0000_0000)) == Ordering::Greater ==> order(float(other), float(0)) != Ordering::Less)
    }),
{
    let sign = 0x8000_0000_0000_0000u64;
    assert(!(sign & 0x7fff_ffff_ffff_ffff > 0x7ff0_0000_0000_0000) && !(0u64 & 0x7fff_ffff_ffff_ffff > 0x7ff0_0000_0000_0000)
        && sign & sign != 0 && 0u64 & sign == 0 && 0u64 ^ sign == sign && !sign == 0x7fff_ffff_ffff_ffff) by (bit_vector)
        requires sign == 0x8000_0000_0000_0000u64;
    assert(!(other & 0x7fff_ffff_ffff_ffff > 0x7ff0_0000_0000_0000)
        ==> (other & 0x8000_0000_0000_0000 == 0 ==> (other ^ 0x8000_0000_0000_0000) < 0xffff_ffff_ffff_ffff)
            && (other & 0x8000_0000_0000_0000 != 0 ==> !other < 0xffff_ffff_ffff_ffff)) by (bit_vector);
}

}
