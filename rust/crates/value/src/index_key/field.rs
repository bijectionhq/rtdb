//! One indexed value in key order: a tag ordering the variants, then a prefix-free body ordered within its variant.
//!
//! Two different values differ at a byte inside both encodings, and that byte orders them as their values are.
//! So no tuple of values has a key that equals, begins or sorts against another tuple's, whatever follows it.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use super::ordered::ordered_spec;
use super::ordered::ordered_bytes;
use crate::big_endian;
#[cfg(verus_keep_ghost)]
use crate::lex;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A value an ordered key holds. A float is its order word ([`crate::float_bits::key`]).
#[derive(Clone, Copy)]
pub enum Scalar<'a> {
    Null,
    Bool(bool),
    Int64(i64),
    Float64(u64),
    Utf8(&'a [u8]),
    Binary(&'a [u8]),
    Timestamp(i64),
    Id(&'a [u8]),
    /// Every integer width of a SQL column, compared as one number.
    Int128(i128),
    /// A precision, the order byte of a scale and a coefficient. Only values of one precision and scale compare as numbers.
    Decimal(u8, u8, i128),
    /// Days since the Unix epoch.
    Day(i64),
    /// A SQL value with no place in key order. All of them share one key.
    Unordered,
}

#[cfg(verus_keep_ghost)]
verus! {

pub enum Key {
    Null,
    Bool(bool),
    Int64(i64),
    Float64(u64),
    Utf8(Seq<u8>),
    Binary(Seq<u8>),
    Timestamp(i64),
    Id(Seq<u8>),
    Int128(i128),
    Decimal(u8, u8, i128),
    Day(i64),
    Unordered,
}

pub open spec fn key(scalar: Scalar<'_>) -> Key {
    match scalar {
        Scalar::Null => Key::Null,
        Scalar::Bool(flag) => Key::Bool(flag),
        Scalar::Int64(number) => Key::Int64(number),
        Scalar::Float64(word) => Key::Float64(word),
        Scalar::Utf8(text) => Key::Utf8(text@),
        Scalar::Binary(bytes) => Key::Binary(bytes@),
        Scalar::Timestamp(micros) => Key::Timestamp(micros),
        Scalar::Id(bytes) => Key::Id(bytes@),
        Scalar::Int128(number) => Key::Int128(number),
        Scalar::Decimal(precision, scale, coefficient) => Key::Decimal(precision, scale, coefficient),
        Scalar::Day(day) => Key::Day(day),
        Scalar::Unordered => Key::Unordered,
    }
}

pub open spec fn tag(key: Key) -> u8 {
    match key {
        Key::Null => 1u8,
        Key::Bool(_) => 2u8,
        Key::Int64(_) => 3u8,
        Key::Float64(_) => 4u8,
        Key::Utf8(_) => 5u8,
        Key::Binary(_) => 6u8,
        Key::Timestamp(_) => 7u8,
        Key::Id(_) => 8u8,
        Key::Int128(_) => 9u8,
        Key::Decimal(_, _, _) => 10u8,
        Key::Day(_) => 11u8,
        Key::Unordered => 12u8,
    }
}

pub open spec fn signed_spec(number: i64) -> u64 { (number as u64) ^ 0x8000_0000_0000_0000u64 }

pub open spec fn wide_spec(number: i128) -> u128 { (number as u128) ^ 0x8000_0000_0000_0000_0000_0000_0000_0000u128 }

pub open spec fn wide_bytes(number: i128) -> Seq<u8> {
    big_endian::bytes((wide_spec(number) >> 64u128) as u64) + big_endian::bytes(wide_spec(number) as u64)
}

pub open spec fn body(key: Key) -> Seq<u8> {
    match key {
        Key::Null => Seq::empty(),
        Key::Bool(flag) => seq![if flag { 1u8 } else { 0u8 }],
        Key::Int64(number) => big_endian::bytes(signed_spec(number)),
        Key::Float64(word) => big_endian::bytes(word),
        Key::Utf8(bytes) => ordered_spec(bytes),
        Key::Binary(bytes) => ordered_spec(bytes),
        Key::Timestamp(micros) => big_endian::bytes(signed_spec(micros)),
        Key::Id(bytes) => ordered_spec(bytes),
        Key::Int128(number) => wide_bytes(number),
        Key::Decimal(precision, scale, coefficient) => seq![precision, scale] + wide_bytes(coefficient),
        Key::Day(day) => big_endian::bytes(signed_spec(day)),
        Key::Unordered => Seq::empty(),
    }
}

pub open spec fn code(key: Key) -> Seq<u8> { seq![tag(key)] + body(key) }

/// The order of values: variants in declaration order, then numbers, order words or bytes.
pub open spec fn key_before(a: Key, b: Key) -> bool {
    tag(a) < tag(b) || match (a, b) {
        (Key::Bool(x), Key::Bool(y)) => !x && y,
        (Key::Int64(x), Key::Int64(y)) => x < y,
        (Key::Float64(x), Key::Float64(y)) => x < y,
        (Key::Utf8(x), Key::Utf8(y)) => lex::before(x, y),
        (Key::Binary(x), Key::Binary(y)) => lex::before(x, y),
        (Key::Timestamp(x), Key::Timestamp(y)) => x < y,
        (Key::Id(x), Key::Id(y)) => lex::before(x, y),
        (Key::Int128(x), Key::Int128(y)) => x < y,
        (Key::Decimal(p, s, x), Key::Decimal(q, t, y)) => p < q || (p == q && (s < t || (s == t && x < y))),
        (Key::Day(x), Key::Day(y)) => x < y,
        _ => false,
    }
}

pub open spec fn tuple_code(keys: Seq<Key>) -> Seq<u8>
    decreases keys.len(),
{
    if keys.len() == 0 { Seq::empty() } else { code(keys[0]) + tuple_code(keys.drop_first()) }
}

/// The suffix of an ordered entry: its indexed values, then its row id.
pub open spec fn row_code(keys: Seq<Key>, id: Seq<u8>) -> Seq<u8> { tuple_code(keys) + ordered_spec(id) }

pub open spec fn tuple_before(a: Seq<Key>, b: Seq<Key>) -> bool
    decreases a.len(),
{
    a.len() > 0 && b.len() > 0
        && (if a[0] == b[0] { tuple_before(a.drop_first(), b.drop_first()) } else { key_before(a[0], b[0]) })
}

pub open spec fn row_before(a: Seq<Key>, id: Seq<u8>, b: Seq<Key>, other: Seq<u8>) -> bool {
    if a == b { lex::before(id, other) } else { tuple_before(a, b) }
}

/// Byte `i` lies inside both keys, is the first where they differ, and is the smaller in `a` exactly when `less`.
pub open spec fn splits(a: Seq<u8>, b: Seq<u8>, i: int, less: bool) -> bool {
    lex::shared(a, b, i) && i < a.len() && i < b.len() && a[i] != b[i] && (a[i] < b[i]) == less
}

/// Neither what precedes nor what follows changes where two keys split.
pub proof fn split_extends(prefix: Seq<u8>, a: Seq<u8>, x: Seq<u8>, b: Seq<u8>, y: Seq<u8>, i: int, less: bool)
    requires splits(a, b, i, less),
    ensures
        splits(prefix + a + x, prefix + b + y, prefix.len() + i, less),
        lex::before(prefix + a + x, prefix + b + y) == less,
        lex::before(prefix + b + y, prefix + a + x) == !less,
{
    let left = prefix + a + x;
    let right = prefix + b + y;
    let at = prefix.len() + i;
    assert(left[at] == a[i] && right[at] == b[i]);
    assert forall|n: int| 0 <= n < at implies left[n] == right[n] by {
        if n >= prefix.len() {
            assert(left[n] == a[n - prefix.len()] && right[n] == b[n - prefix.len()]);
        }
    }
    assert(lex::shared(left, right, at) && lex::shared(right, left, at));
    lex::first_difference(left, right, at);
    lex::first_difference(right, left, at);
}

pub proof fn split_orders(a: Seq<u8>, b: Seq<u8>, i: int, less: bool)
    requires splits(a, b, i, less),
    ensures a != b, lex::before(a, b) == less, lex::before(b, a) == !less,
{
    let none = Seq::<u8>::empty();
    split_extends(none, a, none, b, none, i, less);
    assert(none + a + none =~= a);
    assert(none + b + none =~= b);
}

/// Two words differ first at a byte that orders them.
pub proof fn words_split(a: u64, b: u64) -> (i: int)
    requires a != b,
    ensures splits(big_endian::bytes(a), big_endian::bytes(b), i, a < b),
{
    let x = big_endian::bytes(a);
    let y = big_endian::bytes(b);
    if x[0] != y[0] {
        assert((a >> 56u64) as u8 != (b >> 56u64) as u8
            ==> (a < b) == (((a >> 56u64) as u8) < ((b >> 56u64) as u8))) by (bit_vector);
        0
    } else if x[1] != y[1] {
        assert((a >> 56u64) as u8 == (b >> 56u64) as u8 && (a >> 48u64) as u8 != (b >> 48u64) as u8
            ==> (a < b) == (((a >> 48u64) as u8) < ((b >> 48u64) as u8))) by (bit_vector);
        1
    } else if x[2] != y[2] {
        assert((a >> 56u64) as u8 == (b >> 56u64) as u8 && (a >> 48u64) as u8 == (b >> 48u64) as u8 && (a >> 40u64) as u8 != (b >> 40u64) as u8
            ==> (a < b) == (((a >> 40u64) as u8) < ((b >> 40u64) as u8))) by (bit_vector);
        2
    } else if x[3] != y[3] {
        assert((a >> 56u64) as u8 == (b >> 56u64) as u8 && (a >> 48u64) as u8 == (b >> 48u64) as u8 && (a >> 40u64) as u8 == (b >> 40u64) as u8 && (a >> 32u64) as u8 != (b >> 32u64) as u8
            ==> (a < b) == (((a >> 32u64) as u8) < ((b >> 32u64) as u8))) by (bit_vector);
        3
    } else if x[4] != y[4] {
        assert((a >> 56u64) as u8 == (b >> 56u64) as u8 && (a >> 48u64) as u8 == (b >> 48u64) as u8 && (a >> 40u64) as u8 == (b >> 40u64) as u8 && (a >> 32u64) as u8 == (b >> 32u64) as u8 && (a >> 24u64) as u8 != (b >> 24u64) as u8
            ==> (a < b) == (((a >> 24u64) as u8) < ((b >> 24u64) as u8))) by (bit_vector);
        4
    } else if x[5] != y[5] {
        assert((a >> 56u64) as u8 == (b >> 56u64) as u8 && (a >> 48u64) as u8 == (b >> 48u64) as u8 && (a >> 40u64) as u8 == (b >> 40u64) as u8 && (a >> 32u64) as u8 == (b >> 32u64) as u8 && (a >> 24u64) as u8 == (b >> 24u64) as u8 && (a >> 16u64) as u8 != (b >> 16u64) as u8
            ==> (a < b) == (((a >> 16u64) as u8) < ((b >> 16u64) as u8))) by (bit_vector);
        5
    } else if x[6] != y[6] {
        assert((a >> 56u64) as u8 == (b >> 56u64) as u8 && (a >> 48u64) as u8 == (b >> 48u64) as u8 && (a >> 40u64) as u8 == (b >> 40u64) as u8 && (a >> 32u64) as u8 == (b >> 32u64) as u8 && (a >> 24u64) as u8 == (b >> 24u64) as u8 && (a >> 16u64) as u8 == (b >> 16u64) as u8 && (a >> 8u64) as u8 != (b >> 8u64) as u8
            ==> (a < b) == (((a >> 8u64) as u8) < ((b >> 8u64) as u8))) by (bit_vector);
        6
    } else if x[7] != y[7] {
        assert((a >> 56u64) as u8 == (b >> 56u64) as u8 && (a >> 48u64) as u8 == (b >> 48u64) as u8 && (a >> 40u64) as u8 == (b >> 40u64) as u8 && (a >> 32u64) as u8 == (b >> 32u64) as u8 && (a >> 24u64) as u8 == (b >> 24u64) as u8 && (a >> 16u64) as u8 == (b >> 16u64) as u8 && (a >> 8u64) as u8 == (b >> 8u64) as u8 && a as u8 != b as u8
            ==> (a < b) == ((a as u8) < (b as u8))) by (bit_vector);
        7
    } else {
        assert(x =~= y);
        big_endian::value_bytes(a);
        big_endian::value_bytes(b);
        assert(false);
        0
    }
}

pub proof fn signed_words(a: i64, b: i64)
    ensures
        (signed_spec(a) < signed_spec(b)) == (a < b),
        (signed_spec(a) == signed_spec(b)) == (a == b),
{
    assert((((a as u64) ^ 0x8000_0000_0000_0000u64) < ((b as u64) ^ 0x8000_0000_0000_0000u64)) == (a < b)) by (bit_vector);
    assert((((a as u64) ^ 0x8000_0000_0000_0000u64) == ((b as u64) ^ 0x8000_0000_0000_0000u64)) == (a == b)) by (bit_vector);
}

proof fn wide_words(a: i128, b: i128)
    ensures ({
        let (x, y) = (wide_spec(a), wide_spec(b));
        let (high, other_high) = ((x >> 64u128) as u64, (y >> 64u128) as u64);
        let (low, other_low) = (x as u64, y as u64);
        &&& (a == b) == (high == other_high && low == other_low)
        &&& (a < b) == (high < other_high || (high == other_high && low < other_low))
    }),
{
    let x = wide_spec(a);
    let y = wide_spec(b);
    assert((x < y) == (a < b) && (x == y) == (a == b)) by (bit_vector)
        requires
            x == (a as u128) ^ 0x8000_0000_0000_0000_0000_0000_0000_0000u128,
            y == (b as u128) ^ 0x8000_0000_0000_0000_0000_0000_0000_0000u128;
    assert((x == y) == ((x >> 64u128) as u64 == (y >> 64u128) as u64 && x as u64 == y as u64)) by (bit_vector);
    assert((x < y) == (((x >> 64u128) as u64) < ((y >> 64u128) as u64)
        || ((x >> 64u128) as u64 == (y >> 64u128) as u64 && (x as u64) < (y as u64)))) by (bit_vector);
}

/// The high word decides, and the low word where the high words agree.
proof fn wide_split(a: i128, b: i128) -> (i: int)
    requires a != b,
    ensures splits(wide_bytes(a), wide_bytes(b), i, a < b),
{
    wide_words(a, b);
    let none = Seq::<u8>::empty();
    let (high, low) = (big_endian::bytes((wide_spec(a) >> 64u128) as u64), big_endian::bytes(wide_spec(a) as u64));
    let (other_high, other_low) = (big_endian::bytes((wide_spec(b) >> 64u128) as u64), big_endian::bytes(wide_spec(b) as u64));
    if (wide_spec(a) >> 64u128) as u64 != (wide_spec(b) >> 64u128) as u64 {
        let at = words_split((wide_spec(a) >> 64u128) as u64, (wide_spec(b) >> 64u128) as u64);
        split_extends(none, high, low, other_high, other_low, at, a < b);
        assert(none + high + low =~= wide_bytes(a));
        assert(none + other_high + other_low =~= wide_bytes(b));
        at
    } else {
        let at = words_split(wide_spec(a) as u64, wide_spec(b) as u64);
        split_extends(high, low, none, other_low, none, at, a < b);
        assert(high + low + none =~= wide_bytes(a));
        assert(high + other_low + none =~= wide_bytes(b));
        8 + at
    }
}

proof fn same_head_keeps_order(a: Seq<u8>, b: Seq<u8>)
    requires a.len() > 0, b.len() > 0, a[0] == b[0],
    ensures lex::before(a, b) == lex::before(a.drop_first(), b.drop_first()),
{
    let x = a.drop_first();
    let y = b.drop_first();
    if lex::before(x, y) {
        let i = choose|i: int| #[trigger] lex::shared(x, y, i) && lex::smaller(x, y, i);
        assert forall|n: int| 0 <= n < i + 1 implies a[n] == b[n] by {
            if n > 0 { assert(a[n] == x[n - 1] && b[n] == y[n - 1]); }
        }
        assert(lex::shared(a, b, i + 1));
        assert(lex::smaller(a, b, i + 1));
    }
    if lex::before(a, b) {
        let i = choose|i: int| #[trigger] lex::shared(a, b, i) && lex::smaller(a, b, i);
        assert(i > 0);
        assert forall|n: int| 0 <= n < i - 1 implies x[n] == y[n] by { assert(a[n + 1] == b[n + 1]); }
        assert(lex::shared(x, y, i - 1));
        assert(lex::smaller(x, y, i - 1));
    }
}

/// The terminator `00 01` sorts below an escaped zero `00 FF` and below every other byte, so a string sorts before its extensions.
pub proof fn escaped_split(a: Seq<u8>, b: Seq<u8>) -> (i: int)
    requires a != b,
    ensures splits(ordered_spec(a), ordered_spec(b), i, lex::before(a, b)),
    decreases a.len(),
{
    reveal_with_fuel(ordered_spec, 2);
    let left = ordered_spec(a);
    let right = ordered_spec(b);
    if a.len() == 0 || b.len() == 0 {
        if a.len() == b.len() { assert(a =~= b); }
        assert(lex::shared(a, b, 0));
        lex::first_difference(a, b, 0);
        let longer = if a.len() == 0 { b } else { a };
        if longer[0] == 0 {
            assert(lex::shared(left, right, 1));
            1
        } else {
            assert(lex::shared(left, right, 0));
            0
        }
    } else if a[0] != b[0] {
        assert(lex::shared(a, b, 0));
        lex::first_difference(a, b, 0);
        assert(lex::shared(left, right, 0));
        0
    } else {
        let x = a.drop_first();
        let y = b.drop_first();
        if x == y {
            assert(a =~= seq![a[0]] + x);
            assert(b =~= seq![b[0]] + y);
        }
        same_head_keeps_order(a, b);
        let rest = escaped_split(x, y);
        let head = if a[0] == 0 { seq![0u8, 255u8] } else { seq![a[0]] };
        let none = Seq::<u8>::empty();
        split_extends(head, ordered_spec(x), none, ordered_spec(y), none, rest, lex::before(x, y));
        assert(head + ordered_spec(x) + none =~= left);
        assert(head + ordered_spec(y) + none =~= right);
        head.len() + rest
    }
}

proof fn bodies_split(a: Key, b: Key) -> (i: int)
    requires a != b, tag(a) == tag(b),
    ensures splits(body(a), body(b), i, key_before(a, b)),
{
    match (a, b) {
        (Key::Bool(_), Key::Bool(_)) => {
            assert(lex::shared(body(a), body(b), 0));
            0
        },
        (Key::Int64(x), Key::Int64(y)) => {
            signed_words(x, y);
            words_split(signed_spec(x), signed_spec(y))
        },
        (Key::Timestamp(x), Key::Timestamp(y)) => {
            signed_words(x, y);
            words_split(signed_spec(x), signed_spec(y))
        },
        (Key::Float64(x), Key::Float64(y)) => words_split(x, y),
        (Key::Utf8(x), Key::Utf8(y)) => escaped_split(x, y),
        (Key::Binary(x), Key::Binary(y)) => escaped_split(x, y),
        (Key::Id(x), Key::Id(y)) => escaped_split(x, y),
        (Key::Int128(x), Key::Int128(y)) => wide_split(x, y),
        (Key::Day(x), Key::Day(y)) => {
            signed_words(x, y);
            words_split(signed_spec(x), signed_spec(y))
        },
        (Key::Decimal(p, s, x), Key::Decimal(q, t, y)) => {
            if p != q {
                assert(lex::shared(body(a), body(b), 0));
                0
            } else if s != t {
                assert(lex::shared(body(a), body(b), 1));
                1
            } else {
                let at = wide_split(x, y);
                let none = Seq::<u8>::empty();
                split_extends(seq![p, s], wide_bytes(x), none, wide_bytes(y), none, at, x < y);
                assert(seq![p, s] + wide_bytes(x) + none =~= body(a));
                assert(seq![p, s] + wide_bytes(y) + none =~= body(b));
                2 + at
            }
        },
        _ => {
            assert(false);
            0
        },
    }
}

/// Two different values split inside both encodings, in value order.
pub proof fn keys_split(a: Key, b: Key) -> (i: int)
    requires a != b,
    ensures splits(code(a), code(b), i, key_before(a, b)),
{
    if tag(a) != tag(b) {
        assert(lex::shared(code(a), code(b), 0));
        0
    } else {
        let inner = bodies_split(a, b);
        let none = Seq::<u8>::empty();
        split_extends(seq![tag(a)], body(a), none, body(b), none, inner, key_before(a, b));
        assert(seq![tag(a)] + body(a) + none =~= code(a));
        assert(seq![tag(b)] + body(b) + none =~= code(b));
        1 + inner
    }
}

/// Two rows of one index differ inside both suffixes, first by their values in index order and then by id.
pub proof fn rows_split(a: Seq<Key>, id: Seq<u8>, b: Seq<Key>, other: Seq<u8>) -> (i: int)
    requires a.len() == b.len(), a != b || id != other,
    ensures
        splits(row_code(a, id), row_code(b, other), i, row_before(a, id, b, other)),
        row_code(a, id) != row_code(b, other),
        lex::before(row_code(a, id), row_code(b, other)) == row_before(a, id, b, other),
        lex::before(row_code(b, other), row_code(a, id)) == !row_before(a, id, b, other),
    decreases a.len(),
{
    let left = row_code(a, id);
    let right = row_code(b, other);
    let less = row_before(a, id, b, other);
    let none = Seq::<u8>::empty();
    let i = if a.len() == 0 {
        assert(a =~= b);
        let at = escaped_split(id, other);
        assert(left =~= ordered_spec(id));
        assert(right =~= ordered_spec(other));
        at
    } else {
        let x = a.drop_first();
        let y = b.drop_first();
        if a[0] != b[0] {
            let at = keys_split(a[0], b[0]);
            split_extends(none, code(a[0]), row_code(x, id), code(b[0]), row_code(y, other), at, key_before(a[0], b[0]));
            assert(none + code(a[0]) + row_code(x, id) =~= left);
            assert(none + code(b[0]) + row_code(y, other) =~= right);
            assert(a != b);
            none.len() + at
        } else {
            if x == y {
                assert(a =~= seq![a[0]] + x);
                assert(b =~= seq![b[0]] + y);
            }
            let at = rows_split(x, id, y, other);
            assert(row_before(x, id, y, other) == less);
            split_extends(code(a[0]), row_code(x, id), none, row_code(y, other), none, at, less);
            assert(code(a[0]) + row_code(x, id) + none =~= left);
            assert(code(b[0]) + row_code(y, other) + none =~= right);
            code(a[0]).len() + at
        }
    };
    split_orders(left, right, i, less);
    i
}

}

/// A signed number as an unsigned word in the same order.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == signed_spec(number)))]
pub fn signed_order(number: i64) -> u64 { (number as u64) ^ 0x8000_0000_0000_0000 }

/// A signed instant or integer as eight bytes ordered as the numbers are.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == big_endian::bytes(signed_spec(micros))))]
pub fn ordered_instant(micros: i64) -> [u8; 8] { big_endian::encode(signed_order(micros)) }

/// Reads the number that [`ordered_instant`] wrote, and the bytes after it. Fewer than eight bytes hold no number.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> key@.len() >= 8,
        out matches Some((number, rest)) ==> key@ == big_endian::bytes(signed_spec(number)) + rest@,
))]
pub fn split_instant(key: &[u8]) -> Option<(i64, &[u8])> {
    match big_endian::split(key) {
        Some((word, rest)) => {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(((((word ^ 0x8000_0000_0000_0000u64) as i64) as u64) ^ 0x8000_0000_0000_0000u64) == word) by (bit_vector);
            };
            Some(((word ^ 0x8000_0000_0000_0000) as i64, rest))
        }
        None => None,
    }
}

/// A signed wide number as its two order words, the high one first.
#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures final(out)@ == old(out)@ + wide_bytes(number),
))]
fn append_wide(number: i128, out: &mut Vec<u8>) {
    let word = (number as u128) ^ 0x8000_0000_0000_0000_0000_0000_0000_0000;
    out.extend_from_slice(&big_endian::encode((word >> 64) as u64));
    out.extend_from_slice(&big_endian::encode(word as u64));
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= old(out)@ + wide_bytes(number)); }
}

/// Appends the encoding of one value.
#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures final(out)@ == old(out)@ + code(key(scalar)),
))]
pub fn append_scalar(scalar: Scalar<'_>, out: &mut Vec<u8>) {
    match scalar {
        Scalar::Null => out.push(1),
        Scalar::Bool(flag) => { out.push(2); out.push(if flag { 1 } else { 0 }); }
        Scalar::Int64(number) => { out.push(3); out.extend_from_slice(&big_endian::encode(signed_order(number))); }
        Scalar::Float64(word) => { out.push(4); out.extend_from_slice(&big_endian::encode(word)); }
        Scalar::Utf8(text) => { out.push(5); ordered_bytes(text, out); }
        Scalar::Binary(bytes) => { out.push(6); ordered_bytes(bytes, out); }
        Scalar::Timestamp(micros) => { out.push(7); out.extend_from_slice(&big_endian::encode(signed_order(micros))); }
        Scalar::Id(bytes) => { out.push(8); ordered_bytes(bytes, out); }
        Scalar::Int128(number) => { out.push(9); append_wide(number, out); }
        Scalar::Decimal(precision, scale, coefficient) => {
            out.push(10);
            out.push(precision);
            out.push(scale);
            append_wide(coefficient, out);
        }
        Scalar::Day(day) => { out.push(11); out.extend_from_slice(&big_endian::encode(signed_order(day))); }
        Scalar::Unordered => out.push(12),
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= old(out)@ + code(key(scalar))); }
}
