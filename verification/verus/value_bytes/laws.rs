// Two rows have the same bytes exactly where nothing that a row holds tells them apart.
//
// Left open: that each map in a row was built by the order of its names, which vstd lets no program state of a map that came
// from code that Verus does not read. And that the derived `==` of `Value` is `alike` with one NaN, which a test compares.

use std::collections::BTreeMap;

use crate::{big_endian, lex, model::Value, signed_bytes, text_order::texts_are_ordered, value_bytes::*};
use vstd::{prelude::*, std_specs::btree::*, utf8::{encode_utf8, encode_utf8_decode_utf8}};

verus! {

broadcast use {vstd::map::axiom_map_index_decreases, axiom_btree_map_decreases};

/// Whether nothing that is written of a value tells two of them apart: the same kind, numbers, bytes and texts, down to what
/// stands under one name. With `one_nan` every NaN is one. The two zeros stay two, and so do 5.0 and 5.00.
pub(crate) open spec fn alike(a: Value, b: Value, one_nan: bool) -> bool
    decreases a,
{
    match (a, b) {
        (Value::Null, Value::Null) => true,
        (Value::Bool(x), Value::Bool(y)) => x == y,
        (Value::Int64(x), Value::Int64(y)) => x == y,
        (Value::Timestamp(x), Value::Timestamp(y)) => x == y,
        (Value::Float64(x), Value::Float64(y)) => shown64(x.word(), one_nan) == shown64(y.word(), one_nan),
        (Value::Decimal { scale: s, unscaled: x }, Value::Decimal { scale: t, unscaled: y }) => s == t && x == y,
        (Value::Point { lon: e, lat: n }, Value::Point { lon: f, lat: o }) =>
            shown64(e.word(), one_nan) == shown64(f.word(), one_nan) && shown64(n.word(), one_nan) == shown64(o.word(), one_nan),
        (Value::Utf8(x), Value::Utf8(y)) => x@ == y@,
        (Value::Binary(x), Value::Binary(y)) => x@ == y@,
        (Value::Id(x), Value::Id(y)) => x@ == y@,
        (Value::Geometry(x), Value::Geometry(y)) => x@ == y@,
        (Value::Vector(x), Value::Vector(y)) => {
            &&& x.len() == y.len()
            &&& forall|i: int| 0 <= i < x.len() ==> shown32((#[trigger] x[i]).word(), one_nan) == shown32(y[i].word(), one_nan)
        },
        (Value::List(x), Value::List(y)) => {
            &&& x.len() == y.len()
            &&& forall|i: int| 0 <= i < x.len() ==> alike(#[trigger] x[i], y[i], one_nan)
        },
        (Value::Struct(x), Value::Struct(y)) => {
            &&& forall|name: String| #[trigger] x@.contains_key(name) ==>
                exists|other: String| #[trigger] y@.contains_key(other) && other@ == name@ && alike(x@[name], y@[other], one_nan)
            &&& forall|other: String| #[trigger] y@.contains_key(other) ==>
                exists|name: String| #[trigger] x@.contains_key(name) && name@ == other@
        },
        _ => false,
    }
}

/// The same of the columns of two rows.
pub(crate) open spec fn rows_alike(x: BTreeMap<String, Value>, y: BTreeMap<String, Value>, one_nan: bool) -> bool {
    &&& forall|name: String| #[trigger] x@.contains_key(name) ==>
        exists|other: String| #[trigger] y@.contains_key(other) && other@ == name@ && alike(x@[name], y@[other], one_nan)
    &&& forall|other: String| #[trigger] y@.contains_key(other) ==>
        exists|name: String| #[trigger] x@.contains_key(name) && name@ == other@
}

proof fn behind_one_byte(a: u8, b: u8, x: Seq<u8>, y: Seq<u8>)
    requires seq![a] + x == seq![b] + y,
    ensures a == b, x == y,
{
    big_endian::heads(seq![a], seq![b], x, y);
    assert(seq![a][0] == seq![b][0]);
}

/// Whatever follows a string of bytes behind its length, its end is known.
proof fn a_block_ends(a: Seq<u8>, b: Seq<u8>, x: Seq<u8>, y: Seq<u8>)
    requires block(a) + x == block(b) + y, a.len() <= u64::MAX, b.len() <= u64::MAX,
    ensures a == b, x == y,
{
    assert(block(a) + x =~= counted(a.len()) + (a + x));
    assert(block(b) + y =~= counted(b.len()) + (b + y));
    big_endian::ends(a.len() as u64, b.len() as u64, a + x, b + y);
    big_endian::heads(a, b, x, y);
}

proof fn numbers_end(a: Seq<u32>, b: Seq<u32>, upto: nat, x: Seq<u8>, y: Seq<u8>)
    requires numbers_code(a, upto) + x == numbers_code(b, upto) + y, upto <= a.len(), upto <= b.len(),
    ensures x == y, forall|i: int| 0 <= i < upto ==> #[trigger] a[i] == b[i],
    decreases upto,
{
    if upto == 0 {
        assert(Seq::<u8>::empty() + x =~= x);
        assert(Seq::<u8>::empty() + y =~= y);
    } else {
        let before = (upto - 1) as nat;
        let (one, other) = (big_endian::bytes32(a[upto - 1]), big_endian::bytes32(b[upto - 1]));
        assert(numbers_code(a, upto) + x =~= numbers_code(a, before) + (one + x));
        assert(numbers_code(b, upto) + y =~= numbers_code(b, before) + (other + y));
        numbers_end(a, b, before, one + x, other + y);
        big_endian::heads(one, other, x, y);
        big_endian::value_bytes32(a[upto - 1]);
        big_endian::value_bytes32(b[upto - 1]);
    }
}

/// VALUE-BYTES-1. Whatever follows the bytes of a value, they end where they end, and they say one thing.
pub(crate) proof fn the_bytes_of_a_value_end(a: Said, b: Said, x: Seq<u8>, y: Seq<u8>)
    requires formed(a), formed(b), code(a) + x == code(b) + y,
    ensures a == b, x == y,
    decreases a, 0nat,
{
    let rest = |said: Said| match said {
        Said::Word { tag, word } => word,
        Said::Text { tag, text } => block(text),
        Said::Numbers(numbers) => counted(numbers.len()) + numbers_code(numbers, numbers.len()),
        Said::List(parts) => counted(parts.len()) + list_code(parts, parts.len()),
        Said::Struct(parts) => counted(parts.len()) + fields_code(parts, parts.len()),
    };
    let first = |said: Said| match said {
        Said::Word { tag, .. } => tag,
        Said::Text { tag, .. } => tag,
        Said::Numbers(_) => VECTOR,
        Said::List(_) => LIST,
        Said::Struct(_) => STRUCT,
    };
    assert(code(a) + x =~= seq![first(a)] + (rest(a) + x));
    assert(code(b) + y =~= seq![first(b)] + (rest(b) + y));
    behind_one_byte(first(a), first(b), rest(a) + x, rest(b) + y);
    match (a, b) {
        (Said::Word { word: one, .. }, Said::Word { word: other, .. }) => { big_endian::heads(one, other, x, y); },
        (Said::Text { text: one, .. }, Said::Text { text: other, .. }) => { a_block_ends(one, other, x, y); },
        (Said::Numbers(one), Said::Numbers(other)) => {
            let (m, n) = (one.len(), other.len());
            assert(rest(a) + x =~= counted(m) + (numbers_code(one, m) + x));
            assert(rest(b) + y =~= counted(n) + (numbers_code(other, n) + y));
            big_endian::ends(m as u64, n as u64, numbers_code(one, m) + x, numbers_code(other, n) + y);
            numbers_end(one, other, m, x, y);
            assert(one =~= other);
        },
        (Said::List(one), Said::List(other)) => {
            let (m, n) = (one.len(), other.len());
            assert(rest(a) + x =~= counted(m) + (list_code(one, m) + x));
            assert(rest(b) + y =~= counted(n) + (list_code(other, n) + y));
            big_endian::ends(m as u64, n as u64, list_code(one, m) + x, list_code(other, n) + y);
            values_end(one, other, m, x, y);
            assert(one =~= other);
        },
        (Said::Struct(one), Said::Struct(other)) => {
            assert(rest(a) + x == fields_block(one) + x);
            assert(rest(b) + y == fields_block(other) + y);
            let (m, n) = (one.len(), other.len());
            assert(fields_block(one) + x =~= counted(m) + (fields_code(one, m) + x));
            assert(fields_block(other) + y =~= counted(n) + (fields_code(other, n) + y));
            big_endian::ends(m as u64, n as u64, fields_code(one, m) + x, fields_code(other, n) + y);
            fields_end(one, other, m, x, y);
            assert(one =~= other);
        },
        _ => { assert(false); },
    }
}

proof fn values_end(a: Seq<Said>, b: Seq<Said>, upto: nat, x: Seq<u8>, y: Seq<u8>)
    requires
        upto <= a.len(),
        upto <= b.len(),
        forall|i: int| 0 <= i < a.len() ==> formed(#[trigger] a[i]),
        forall|i: int| 0 <= i < b.len() ==> formed(#[trigger] b[i]),
        list_code(a, upto) + x == list_code(b, upto) + y,
    ensures x == y, forall|i: int| 0 <= i < upto ==> #[trigger] a[i] == b[i],
    decreases a, upto,
{
    if upto == 0 {
        assert(Seq::<u8>::empty() + x =~= x);
        assert(Seq::<u8>::empty() + y =~= y);
    } else {
        let before = (upto - 1) as nat;
        let (one, other) = (a[upto - 1], b[upto - 1]);
        assert(list_code(a, upto) + x =~= list_code(a, before) + (code(one) + x));
        assert(list_code(b, upto) + y =~= list_code(b, before) + (code(other) + y));
        values_end(a, b, before, code(one) + x, code(other) + y);
        the_bytes_of_a_value_end(one, other, x, y);
    }
}

proof fn fields_end(a: Seq<(Seq<u8>, Said)>, b: Seq<(Seq<u8>, Said)>, upto: nat, x: Seq<u8>, y: Seq<u8>)
    requires
        upto <= a.len(),
        upto <= b.len(),
        fields_formed(a),
        fields_formed(b),
        fields_code(a, upto) + x == fields_code(b, upto) + y,
    ensures x == y, forall|i: int| 0 <= i < upto ==> #[trigger] a[i] == b[i],
    decreases a, upto,
{
    if upto == 0 {
        assert(Seq::<u8>::empty() + x =~= x);
        assert(Seq::<u8>::empty() + y =~= y);
    } else {
        let before = (upto - 1) as nat;
        let (one, other) = (a[upto - 1], b[upto - 1]);
        assert(fields_code(a, upto) + x =~= fields_code(a, before) + (block(one.0) + (code(one.1) + x)));
        assert(fields_code(b, upto) + y =~= fields_code(b, before) + (block(other.0) + (code(other.1) + y)));
        fields_end(a, b, before, block(one.0) + (code(one.1) + x), block(other.0) + (code(other.1) + y));
        a_block_ends(one.0, other.0, code(one.1) + x, code(other.1) + y);
        the_bytes_of_a_value_end(one.1, other.1, x, y);
    }
}

/// VALUE-BYTES-2. Whatever follows the bytes of a row, they end where they end, and they say one row. So the bytes of several
/// rows, one after another, say each of them.
pub(crate) proof fn the_bytes_of_a_row_end(a: Seq<(Seq<u8>, Said)>, b: Seq<(Seq<u8>, Said)>, x: Seq<u8>, y: Seq<u8>)
    requires fields_formed(a), fields_formed(b), fields_block(a) + x == fields_block(b) + y,
    ensures a == b, x == y,
{
    let (m, n) = (a.len(), b.len());
    assert(fields_block(a) + x =~= counted(m) + (fields_code(a, m) + x));
    assert(fields_block(b) + y =~= counted(n) + (fields_code(b, n) + y));
    big_endian::ends(m as u64, n as u64, fields_code(a, m) + x, fields_code(b, n) + y);
    fields_end(a, b, m, x, y);
    assert(a =~= b);
}

proof fn one_text(a: Seq<char>, b: Seq<char>)
    requires encode_utf8(a) == encode_utf8(b),
    ensures a == b,
{
    encode_utf8_decode_utf8(a);
    encode_utf8_decode_utf8(b);
}

/// A map that was built by the order of its names holds one key for a text.
proof fn one_key(of: BTreeMap<String, Value>, a: String, b: String)
    requires btree_map_inv(&of), of@.contains_key(a), of@.contains_key(b), a@ == b@,
    ensures a == b,
{
    texts_are_ordered();
    assert(a.cmp_spec(&b) == core::cmp::Ordering::Equal);
}

/// VALUE-BYTES-3. What says two values says alike values.
pub(crate) proof fn one_meaning(said: Said, a: Value, b: Value, one_nan: bool)
    requires means(said, a, one_nan), means(said, b, one_nan), sound(a), sound(b),
    ensures alike(a, b, one_nan),
    decreases said,
{
    match (said, a, b) {
        (_, Value::Bool(p), Value::Bool(q)) => {
            assert(seq![if p { 1u8 } else { 0u8 }][0] == seq![if q { 1u8 } else { 0u8 }][0]);
        },
        (_, Value::Int64(p), Value::Int64(q)) | (_, Value::Timestamp(p), Value::Timestamp(q)) => {
            big_endian::value_bytes(p as u64);
            big_endian::value_bytes(q as u64);
            assert(p == q) by (bit_vector) requires p as u64 == q as u64;
        },
        (_, Value::Float64(p), Value::Float64(q)) => {
            big_endian::value_bytes(shown64(p.word(), one_nan));
            big_endian::value_bytes(shown64(q.word(), one_nan));
        },
        (_, Value::Decimal { scale: s, unscaled: p }, Value::Decimal { scale: t, unscaled: q }) => {
            behind_one_byte(s, t, signed_bytes::bytes(p), signed_bytes::bytes(q));
            signed_bytes::one_number(p, q);
        },
        (_, Value::Point { lon: e, lat: n }, Value::Point { lon: f, lat: o }) => {
            let (e, n) = (shown64(e.word(), one_nan), shown64(n.word(), one_nan));
            let (f, o) = (shown64(f.word(), one_nan), shown64(o.word(), one_nan));
            big_endian::ends(e, f, big_endian::bytes(n), big_endian::bytes(o));
            big_endian::value_bytes(n);
            big_endian::value_bytes(o);
        },
        (_, Value::Utf8(p), Value::Utf8(q)) => { one_text(p@, q@); },
        (Said::Numbers(numbers), Value::Vector(p), Value::Vector(q)) => {
            assert forall|i: int| 0 <= i < p.len() implies
                shown32((#[trigger] p[i]).word(), one_nan) == shown32(q[i].word(), one_nan) by {
                assert(numbers[i] == shown32(p[i].word(), one_nan));
            }
        },
        (Said::List(parts), Value::List(p), Value::List(q)) => {
            assert forall|i: int| 0 <= i < p.len() implies alike(#[trigger] p[i], q[i], one_nan) by {
                assert(means(parts[i], p[i], one_nan) && means(parts[i], q[i], one_nan));
                assert(sound(p[i]) && sound(q[i]));
                one_meaning(parts[i], p[i], q[i], one_nan);
            }
        },
        (Said::Struct(parts), Value::Struct(p), Value::Struct(q)) => {
            one_row(parts, p, q, one_nan);
        },
        _ => {},
    }
}

/// The same of the columns of a row.
pub(crate) proof fn one_row(parts: Seq<(Seq<u8>, Said)>, p: BTreeMap<String, Value>, q: BTreeMap<String, Value>, one_nan: bool)
    requires fields_mean(parts, p, one_nan), fields_mean(parts, q, one_nan), columns_sound(p), columns_sound(q),
    ensures rows_alike(p, q, one_nan),
    decreases parts,
{
    assert forall|name: String| #[trigger] p@.contains_key(name) implies
        exists|other: String| #[trigger] q@.contains_key(other) && other@ == name@ && alike(p@[name], q@[other], one_nan) by {
        let i = choose|i: int| 0 <= i < parts.len() && (#[trigger] parts[i]).0 == encode_utf8(name@);
        let own = choose|own: String| #[trigger] p@.contains_key(own) && parts[i].0 == encode_utf8(own@)
            && means(parts[i].1, p@[own], one_nan);
        let other = choose|other: String| #[trigger] q@.contains_key(other) && parts[i].0 == encode_utf8(other@)
            && means(parts[i].1, q@[other], one_nan);
        one_text(own@, name@);
        one_text(other@, name@);
        one_key(p, own, name);
        one_meaning(parts[i].1, p@[name], q@[other], one_nan);
    }
    assert forall|other: String| #[trigger] q@.contains_key(other) implies
        exists|name: String| #[trigger] p@.contains_key(name) && name@ == other@ by {
        let i = choose|i: int| 0 <= i < parts.len() && (#[trigger] parts[i]).0 == encode_utf8(other@);
        let name = choose|name: String| #[trigger] p@.contains_key(name) && parts[i].0 == encode_utf8(name@)
            && means(parts[i].1, p@[name], one_nan);
        one_text(name@, other@);
    }
}

/// Whether some part stands under `name`.
spec fn holds(parts: Seq<(Seq<u8>, Said)>, name: Seq<u8>) -> bool {
    exists|i: int| 0 <= i < parts.len() && (#[trigger] parts[i]).0 == name
}

/// Two ascending listings of the same names are one listing, up to `upto`.
proof fn listed_alike(a: Seq<(Seq<u8>, Said)>, b: Seq<(Seq<u8>, Said)>, upto: nat)
    requires
        ascends(a), ascends(b), upto <= a.len(), upto <= b.len(),
        forall|i: int| 0 <= i < a.len() ==> holds(b, (#[trigger] a[i]).0),
        forall|i: int| 0 <= i < b.len() ==> holds(a, (#[trigger] b[i]).0),
    ensures forall|i: int| 0 <= i < upto ==> (#[trigger] a[i]).0 == b[i].0,
    decreases upto,
{
    if upto > 0 {
        listed_alike(a, b, (upto - 1) as nat);
        let last = upto - 1;
        let (one, other) = (a[last].0, b[last].0);
        assert(holds(b, a[last].0) && holds(a, b[last].0));
        let j = choose|j: int| 0 <= j < b.len() && (#[trigger] b[j]).0 == one;
        let k = choose|k: int| 0 <= k < a.len() && (#[trigger] a[k]).0 == other;
        lex::order(one, one);
        lex::order(other, other);
        lex::order(one, other);
        if j < last { assert(a[j].0 == b[j].0); assert(lex::before(a[j].0, a[last].0)); }
        if k < last { assert(a[k].0 == b[k].0); assert(lex::before(b[k].0, b[last].0)); }
        if j > last && k > last {
            assert(lex::before(b[last].0, b[j].0));
            assert(lex::before(a[last].0, a[k].0));
        }
    }
}

proof fn one_listing(a: Seq<(Seq<u8>, Said)>, b: Seq<(Seq<u8>, Said)>)
    requires
        ascends(a), ascends(b),
        forall|i: int| 0 <= i < a.len() ==> holds(b, (#[trigger] a[i]).0),
        forall|i: int| 0 <= i < b.len() ==> holds(a, (#[trigger] b[i]).0),
    ensures a.len() == b.len(), forall|i: int| 0 <= i < a.len() ==> (#[trigger] a[i]).0 == b[i].0,
{
    let shorter = if a.len() < b.len() { a.len() } else { b.len() };
    listed_alike(a, b, shorter);
    if a.len() < b.len() {
        let next = b[shorter as int].0;
        assert(holds(a, next));
        let k = choose|k: int| 0 <= k < a.len() && (#[trigger] a[k]).0 == next;
        assert(a[k].0 == b[k].0);
        assert(lex::before(b[k].0, b[shorter as int].0));
        lex::order(next, next);
    }
    if b.len() < a.len() {
        let next = a[shorter as int].0;
        assert(holds(b, next));
        let k = choose|k: int| 0 <= k < b.len() && (#[trigger] b[k]).0 == next;
        assert(a[k].0 == b[k].0);
        assert(lex::before(a[k].0, a[shorter as int].0));
        lex::order(next, next);
    }
}

/// VALUE-BYTES-4. Alike values are written alike.
pub(crate) proof fn one_writing(s: Said, t: Said, a: Value, b: Value, one_nan: bool)
    requires means(s, a, one_nan), means(t, b, one_nan), alike(a, b, one_nan), sound(a), sound(b),
    ensures s == t,
    decreases s,
{
    match (s, t, a, b) {
        (Said::Numbers(one), Said::Numbers(other), Value::Vector(p), Value::Vector(q)) => {
            assert forall|i: int| 0 <= i < one.len() implies one[i] == other[i] by {
                assert(shown32(p[i].word(), one_nan) == shown32(q[i].word(), one_nan));
            }
            assert(one =~= other);
        },
        (Said::List(one), Said::List(other), Value::List(p), Value::List(q)) => {
            assert forall|i: int| 0 <= i < one.len() implies one[i] == other[i] by {
                assert(means(one[i], p[i], one_nan) && means(other[i], q[i], one_nan));
                assert(alike(p[i], q[i], one_nan) && sound(p[i]) && sound(q[i]));
                one_writing(one[i], other[i], p[i], q[i], one_nan);
            }
            assert(one =~= other);
        },
        (Said::Struct(one), Said::Struct(other), Value::Struct(p), Value::Struct(q)) => {
            assert(rows_alike(p, q, one_nan));
            one_row_writing(one, other, p, q, one_nan);
        },
        _ => {},
    }
}

/// The same of the columns of a row.
pub(crate) proof fn one_row_writing(
    one: Seq<(Seq<u8>, Said)>, other: Seq<(Seq<u8>, Said)>, p: BTreeMap<String, Value>, q: BTreeMap<String, Value>, one_nan: bool,
)
    requires
        fields_mean(one, p, one_nan), fields_mean(other, q, one_nan), rows_alike(p, q, one_nan), columns_sound(p), columns_sound(q),
    ensures one == other,
    decreases one,
{
    assert forall|i: int| 0 <= i < one.len() implies holds(other, (#[trigger] one[i]).0) by {
        let name = choose|name: String| #[trigger] p@.contains_key(name) && one[i].0 == encode_utf8(name@)
            && means(one[i].1, p@[name], one_nan);
        let same = choose|same: String| #[trigger] q@.contains_key(same) && same@ == name@ && alike(p@[name], q@[same], one_nan);
        let j = choose|j: int| 0 <= j < other.len() && (#[trigger] other[j]).0 == encode_utf8(same@);
        assert(other[j].0 == one[i].0);
    }
    assert forall|i: int| 0 <= i < other.len() implies holds(one, (#[trigger] other[i]).0) by {
        let name = choose|name: String| #[trigger] q@.contains_key(name) && other[i].0 == encode_utf8(name@)
            && means(other[i].1, q@[name], one_nan);
        let same = choose|same: String| #[trigger] p@.contains_key(same) && same@ == name@;
        let j = choose|j: int| 0 <= j < one.len() && (#[trigger] one[j]).0 == encode_utf8(same@);
        assert(one[j].0 == other[i].0);
    }
    one_listing(one, other);
    assert forall|i: int| 0 <= i < one.len() implies one[i] == other[i] by {
        assert(one[i].0 == other[i].0);
        let name = choose|name: String| #[trigger] p@.contains_key(name) && one[i].0 == encode_utf8(name@)
            && means(one[i].1, p@[name], one_nan);
        let held = choose|held: String| #[trigger] q@.contains_key(held) && other[i].0 == encode_utf8(held@)
            && means(other[i].1, q@[held], one_nan);
        let same = choose|same: String| #[trigger] q@.contains_key(same) && same@ == name@ && alike(p@[name], q@[same], one_nan);
        one_text(held@, name@);
        one_key(q, held, same);
        one_writing(one[i].1, other[i].1, p@[name], q@[held], one_nan);
    }
    assert(one =~= other);
}

/// VALUE-BYTES-5. The bytes that a live join keeps of two rows are the same exactly where the rows are alike.
pub(crate) fn equal_bytes_are_equal_rows(one: &BTreeMap<String, Value>, other: &BTreeMap<String, Value>) -> (out: Option<(Vec<u8>, Vec<u8>)>)
    requires columns_sound(*one), columns_sound(*other),
    ensures out matches Some((left, right)) ==> (left@ == right@ <==> rows_alike(*one, *other, true)),
{
    let left = shown_columns(one)?;
    let right = shown_columns(other)?;
    proof {
        let p = choose|p: Seq<(Seq<u8>, Said)>| #[trigger] fields_mean(p, *one, true) && fields_formed(p) && left@ == fields_block(p);
        let q = choose|q: Seq<(Seq<u8>, Said)>| #[trigger] fields_mean(q, *other, true) && fields_formed(q) && right@ == fields_block(q);
        if left@ == right@ {
            the_bytes_of_a_row_end(p, q, Seq::empty(), Seq::empty());
            one_row(p, *one, *other, true);
        }
        if rows_alike(*one, *other, true) { one_row_writing(p, q, *one, *other, true); }
    }
    Some((left, right))
}

}
