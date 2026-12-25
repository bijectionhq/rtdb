//! The bytes of a typed value, of named values, and of the columns of a row. The frame of a contributor carries them, and a
//! live join holds its rows under them.
//!
//! [`Said`] is what the bytes say: a kind, and the numbers, texts and values that stand in it. `means` ties a value to what
//! is said of it, `code` gives the bytes of that, and each writer here is held to both. The laws are in
//! `verification/verus/value_bytes`: whatever follows, the bytes end where they end and say one thing, so two rows have the
//! same bytes exactly where nothing that a row holds tells them apart.
//!
//! The premise is that a map in a value was built by the order of its names (`sound`), as the library builds every map.

#![allow(unexpected_cfgs)]

use std::collections::BTreeMap;

use rtdb_value::{big_endian, float_bits};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use rtdb_value::{lex, signed_bytes, text_order::{texts_are_ordered, texts_compare_by_their_bytes}};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::{prelude::*, std_specs::{btree::*, cmp::OrdSpec, iter::IteratorSpec}, utf8::{encode_utf8, encode_utf8_decode_utf8}};

use super::frame::Frame;
use crate::model::{F32, Value};

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
pub const NULL: u8 = 0;
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
pub const BOOL: u8 = 1;
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
pub const INT64: u8 = 2;
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
pub const FLOAT64: u8 = 3;
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
pub const TIMESTAMP: u8 = 4;
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
pub const DECIMAL: u8 = 5;
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
pub const POINT: u8 = 6;
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
pub const UTF8: u8 = 7;
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
pub const BINARY: u8 = 8;
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
pub const ID: u8 = 9;
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
pub const GEOMETRY: u8 = 10;
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
pub const VECTOR: u8 = 11;
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
pub const LIST: u8 = 12;
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
pub const STRUCT: u8 = 13;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

broadcast use {vstd::map::axiom_map_index_decreases, axiom_btree_map_decreases};

/// What the bytes of a value say.
pub enum Said {
    /// A kind whose bytes have one length.
    Word { tag: u8, word: Seq<u8> },
    /// A kind that holds one text or one string of bytes.
    Text { tag: u8, text: Seq<u8> },
    Numbers(Seq<u32>),
    List(Seq<Said>),
    /// The bytes of each name, and what stands under it.
    Struct(Seq<(Seq<u8>, Said)>),
}

/// How many bytes follow the tag of a kind whose bytes have one length.
pub open spec fn width(tag: u8) -> Option<nat> {
    if tag == NULL { Some(0) }
    else if tag == BOOL { Some(1) }
    else if tag == INT64 || tag == FLOAT64 || tag == TIMESTAMP { Some(8) }
    else if tag == DECIMAL { Some(17) }
    else if tag == POINT { Some(16) }
    else { None }
}

/// Whether every tag is one of its kind, and every length fits in the word that is written of it.
pub open spec fn formed(said: Said) -> bool
    decreases said,
{
    match said {
        Said::Word { tag, word } => width(tag) == Some(word.len()),
        Said::Text { tag, text } => UTF8 <= tag <= GEOMETRY && text.len() <= u64::MAX,
        Said::Numbers(numbers) => numbers.len() <= u64::MAX,
        Said::List(parts) => parts.len() <= u64::MAX && forall|i: int| 0 <= i < parts.len() ==> formed(#[trigger] parts[i]),
        Said::Struct(parts) => fields_formed(parts),
    }
}

pub open spec fn fields_formed(parts: Seq<(Seq<u8>, Said)>) -> bool
    decreases parts,
{
    &&& parts.len() <= u64::MAX
    &&& forall|i: int| 0 <= i < parts.len() ==> (#[trigger] parts[i]).0.len() <= u64::MAX && formed(parts[i].1)
}

pub open spec fn counted(count: nat) -> Seq<u8> { big_endian::bytes(count as u64) }

/// A string of bytes behind its length.
pub open spec fn block(text: Seq<u8>) -> Seq<u8> { counted(text.len()) + text }

pub open spec fn code(said: Said) -> Seq<u8>
    decreases said, 0nat,
{
    match said {
        Said::Word { tag, word } => seq![tag] + word,
        Said::Text { tag, text } => seq![tag] + block(text),
        Said::Numbers(numbers) => seq![VECTOR] + (counted(numbers.len()) + numbers_code(numbers, numbers.len())),
        Said::List(parts) => seq![LIST] + (counted(parts.len()) + list_code(parts, parts.len())),
        Said::Struct(parts) => seq![STRUCT] + (counted(parts.len()) + fields_code(parts, parts.len())),
    }
}

/// The bytes of the first `upto` numbers.
pub open spec fn numbers_code(numbers: Seq<u32>, upto: nat) -> Seq<u8>
    decreases upto,
{
    if upto == 0 { Seq::empty() } else { numbers_code(numbers, (upto - 1) as nat) + big_endian::bytes32(numbers[upto - 1]) }
}

/// The bytes of the first `upto` values of a list.
pub open spec fn list_code(parts: Seq<Said>, upto: nat) -> Seq<u8>
    decreases parts, upto,
{
    if upto == 0 || upto > parts.len() { Seq::empty() }
    else { list_code(parts, (upto - 1) as nat) + code(parts[upto - 1]) }
}

/// The bytes of the first `upto` named values.
pub open spec fn fields_code(parts: Seq<(Seq<u8>, Said)>, upto: nat) -> Seq<u8>
    decreases parts, upto,
{
    if upto == 0 || upto > parts.len() { Seq::empty() }
    else { fields_code(parts, (upto - 1) as nat) + (block(parts[upto - 1].0) + code(parts[upto - 1].1)) }
}

/// The bytes of named values: how many, and each behind its name.
pub open spec fn fields_block(parts: Seq<(Seq<u8>, Said)>) -> Seq<u8> { counted(parts.len()) + fields_code(parts, parts.len()) }

pub open spec fn nan32(bits: u32) -> bool { bits & 0x7fff_ffff > 0x7f80_0000 }

/// The bits that are written of a number: its own, or those of the one NaN.
pub open spec fn shown64(bits: u64, one_nan: bool) -> u64 { if one_nan { float_bits::canonical_of(bits) } else { bits } }

pub open spec fn shown32(bits: u32, one_nan: bool) -> u32 { if one_nan && nan32(bits) { 0x7fc0_0000 } else { bits } }

/// Whether each name stands before the next, by its bytes.
#[verifier::opaque]
pub open spec fn ascends(parts: Seq<(Seq<u8>, Said)>) -> bool {
    forall|a: int, b: int| 0 <= a < b < parts.len() ==> lex::before((#[trigger] parts[a]).0, (#[trigger] parts[b]).0)
}

/// Whether `said` is what `value` holds. `one_nan` says that every NaN is one.
pub open spec fn means(said: Said, value: Value, one_nan: bool) -> bool
    decreases said,
{
    match (said, value) {
        (Said::Word { tag, word }, Value::Null) => tag == NULL && word == Seq::<u8>::empty(),
        (Said::Word { tag, word }, Value::Bool(flag)) => tag == BOOL && word == seq![if flag { 1u8 } else { 0u8 }],
        (Said::Word { tag, word }, Value::Int64(number)) => tag == INT64 && word == big_endian::bytes(number as u64),
        (Said::Word { tag, word }, Value::Timestamp(at)) => tag == TIMESTAMP && word == big_endian::bytes(at as u64),
        (Said::Word { tag, word }, Value::Float64(number)) =>
            tag == FLOAT64 && word == big_endian::bytes(shown64(number.raw(), one_nan)),
        (Said::Word { tag, word }, Value::Decimal { scale, unscaled }) =>
            tag == DECIMAL && word == seq![scale] + signed_bytes::bytes(unscaled),
        (Said::Word { tag, word }, Value::Point { lon, lat }) => tag == POINT
            && word == big_endian::bytes(shown64(lon.raw(), one_nan)) + big_endian::bytes(shown64(lat.raw(), one_nan)),
        (Said::Text { tag, text }, Value::Utf8(held)) => tag == UTF8 && text == encode_utf8(held@),
        (Said::Text { tag, text }, Value::Binary(held)) => tag == BINARY && text == held@,
        (Said::Text { tag, text }, Value::Id(held)) => tag == ID && text == held@,
        (Said::Text { tag, text }, Value::Geometry(held)) => tag == GEOMETRY && text == held@,
        (Said::Numbers(numbers), Value::Vector(of)) => {
            &&& numbers.len() == of.len()
            &&& forall|i: int| 0 <= i < numbers.len() ==> #[trigger] numbers[i] == shown32(of[i].raw(), one_nan)
        },
        (Said::List(parts), Value::List(of)) => {
            &&& parts.len() == of.len()
            &&& forall|i: int| 0 <= i < parts.len() ==> means(#[trigger] parts[i], of[i], one_nan)
        },
        (Said::Struct(parts), Value::Struct(of)) => fields_mean(parts, of, one_nan),
        _ => false,
    }
}

#[verifier::opaque]
pub open spec fn fields_cover(parts: Seq<(Seq<u8>, Said)>, of: BTreeMap<String, Value>) -> bool {
    forall|name: String| #[trigger] of@.contains_key(name) ==>
        exists|i: int| 0 <= i < parts.len() && (#[trigger] parts[i]).0 == encode_utf8(name@)
}

pub(crate) proof fn field_present(parts: Seq<(Seq<u8>, Said)>, of: BTreeMap<String, Value>, name: String)
    requires fields_cover(parts, of), of@.contains_key(name),
    ensures exists|i: int| 0 <= i < parts.len() && (#[trigger] parts[i]).0 == encode_utf8(name@),
{
    reveal(fields_cover);
}

/// Whether `parts` are the named values of `of`: each name once, in the order of the bytes, and no other.
pub open spec fn fields_mean(parts: Seq<(Seq<u8>, Said)>, of: BTreeMap<String, Value>, one_nan: bool) -> bool
    decreases parts,
{
    &&& ascends(parts)
    &&& forall|i: int| 0 <= i < parts.len() ==> exists|name: String| #[trigger] of@.contains_key(name)
        && (#[trigger] parts[i]).0 == encode_utf8(name@) && means(parts[i].1, of@[name], one_nan)
    &&& fields_cover(parts, of)
}

#[verifier::opaque]
pub open spec fn map_inv(of: BTreeMap<String, Value>) -> bool {
    btree_map_inv(&of)
}

/// Whether each map within a value was built by the order of its names.
pub open spec fn sound(value: Value) -> bool
    decreases value,
{
    match value {
        Value::List(of) => forall|i: int| 0 <= i < of.len() ==> sound(#[trigger] of[i]),
        Value::Struct(of) => {
            &&& map_inv(of)
            &&& forall|name: String| #[trigger] of@.contains_key(name) ==> sound(of@[name])
        },
        _ => true,
    }
}

#[verifier::opaque]
pub open spec fn columns_sound(of: BTreeMap<String, Value>) -> bool {
    &&& map_inv(of)
    &&& forall|name: String| #[trigger] of@.contains_key(name) ==> sound(of@[name])
}

pub(crate) proof fn column_is_sound(of: BTreeMap<String, Value>, name: String)
    requires columns_sound(of), of@.contains_key(name),
    ensures sound(of@[name]),
{
    reveal(columns_sound);
}

pub(crate) proof fn columns_map_inv(of: BTreeMap<String, Value>)
    requires columns_sound(of),
    ensures map_inv(of),
{
    reveal(columns_sound);
}

pub(crate) proof fn struct_columns_sound(of: BTreeMap<String, Value>)
    requires sound(Value::Struct(of)),
    ensures columns_sound(of),
{
    reveal(columns_sound);
}

/// Whether lists and structs stand in one another at most `nesting` deep.
pub open spec fn within(said: Said, nesting: nat) -> bool
    decreases said,
{
    match said {
        Said::List(parts) => nesting > 0 && forall|i: int| 0 <= i < parts.len() ==> within(#[trigger] parts[i], (nesting - 1) as nat),
        Said::Struct(parts) => nesting > 0 && fields_within(parts, (nesting - 1) as nat),
        _ => true,
    }
}

pub open spec fn fields_within(parts: Seq<(Seq<u8>, Said)>, nesting: nat) -> bool
    decreases parts,
{
    forall|i: int| 0 <= i < parts.len() ==> within((#[trigger] parts[i]).1, nesting)
}

/// Whether a frame with `used` bytes takes the value: it is nested no deeper than `nesting`, and the count has room for its
/// bytes. Nothing else refuses a value.
pub open spec fn room(used: nat, value: Value, nesting: nat, one_nan: bool) -> bool {
    exists|said: Said| #[trigger] means(said, value, one_nan) && formed(said) && within(said, nesting)
        && used + code(said).len() <= u64::MAX
}

pub open spec fn room_fields(used: nat, of: BTreeMap<String, Value>, nesting: nat, one_nan: bool) -> bool {
    exists|parts: Seq<(Seq<u8>, Said)>| #[trigger] fields_mean(parts, of, one_nan) && fields_formed(parts)
        && fields_within(parts, nesting) && used + fields_block(parts).len() <= u64::MAX
}

/// How many bytes a value has at least. A list and a struct can have more.
pub open spec fn least(value: Value) -> nat {
    match value {
        Value::Null => 1,
        Value::Bool(_) => 2,
        Value::Int64(_) => 9,
        Value::Timestamp(_) => 9,
        Value::Float64(_) => 9,
        Value::Decimal { .. } => 18,
        Value::Point { .. } => 17,
        Value::Utf8(held) => 9 + encode_utf8(held@).len(),
        Value::Binary(held) => 9 + held@.len(),
        Value::Id(held) => 9 + held@.len(),
        Value::Geometry(held) => 9 + held@.len(),
        Value::Vector(of) => 9 + 4 * of@.len(),
        Value::List(_) => 9,
        Value::Struct(_) => 9,
    }
}

/// Whether `after` is `before` with `piece` behind it.
pub(crate) open spec fn adds(before: Frame, after: Frame, piece: Seq<u8>) -> bool {
    &&& after.exact()
    &&& after.used() == before.used() + piece.len()
    &&& after.kept() == match before.kept() { Some(bytes) => Some(bytes + piece), None => None }
}

/// Whether what was put into a frame are the bytes of what `value` holds.
pub(crate) open spec fn wrote(before: Frame, after: Frame, value: Value, one_nan: bool) -> bool {
    exists|said: Said| #[trigger] means(said, value, one_nan) && formed(said) && adds(before, after, code(said))
}

pub(crate) open spec fn wrote_fields(before: Frame, after: Frame, of: BTreeMap<String, Value>, one_nan: bool) -> bool {
    exists|parts: Seq<(Seq<u8>, Said)>| #[trigger] fields_mean(parts, of, one_nan) && fields_formed(parts)
        && adds(before, after, fields_block(parts))
}

/// Two pieces, one after the other.
proof fn adds_both(before: Frame, between: Frame, after: Frame, one: Seq<u8>, other: Seq<u8>)
    requires adds(before, between, one), adds(between, after, other),
    ensures adds(before, after, one + other),
{
    if let Some(bytes) = before.kept() { assert((bytes + one) + other =~= bytes + (one + other)); }
}

/// A frame to which nothing is added.
proof fn adds_nothing(frame: Frame)
    requires frame.exact(),
    ensures adds(frame, frame, Seq::empty()),
{
    if let Some(bytes) = frame.kept() { assert(bytes + Seq::<u8>::empty() =~= bytes); }
}

/// The bytes of a value are its tag and what follows it.
proof fn tag_and_rest(
    before: Frame, tagged: Frame, after: Frame, value: Value, nesting: usize, one_nan: bool, said: Said, tag: u8, rest: Seq<u8>,
)
    requires
        adds(before, tagged, seq![tag]),
        adds(tagged, after, rest),
        means(said, value, one_nan),
        formed(said),
        within(said, nesting as nat),
        code(said) == seq![tag] + rest,
    ensures wrote(before, after, value, one_nan), room(before.used() as nat, value, nesting as nat, one_nan),
{
    adds_both(before, tagged, after, seq![tag], rest);
}

/// What a list holds behind its first values does not change their bytes.
pub(crate) proof fn list_code_kept(one: Seq<Said>, other: Seq<Said>, upto: nat)
    requires upto <= one.len(), upto <= other.len(), forall|i: int| 0 <= i < upto ==> #[trigger] one[i] == other[i],
    ensures list_code(one, upto) == list_code(other, upto),
    decreases upto,
{
    if upto > 0 {
        list_code_kept(one, other, (upto - 1) as nat);
        assert(one[upto - 1] == other[upto - 1]);
    }
}

proof fn fields_code_kept(one: Seq<(Seq<u8>, Said)>, other: Seq<(Seq<u8>, Said)>, upto: nat)
    requires upto <= one.len(), upto <= other.len(), forall|i: int| 0 <= i < upto ==> #[trigger] one[i] == other[i],
    ensures fields_code(one, upto) == fields_code(other, upto),
    decreases upto,
{
    if upto > 0 {
        fields_code_kept(one, other, (upto - 1) as nat);
        assert(one[upto - 1] == other[upto - 1]);
    }
}

#[verifier::opaque]
pub open spec fn walks_ordered(all: Seq<(&String, &Value)>) -> bool {
    forall|a: int, b: int| 0 <= a < b < all.len() ==>
        lex::before(encode_utf8((#[trigger] all[a]).0@), encode_utf8((#[trigger] all[b]).0@))
}

/// Whether a walk of a map meets each of its names once, in the order of the bytes.
pub open spec fn walks(all: Seq<(&String, &Value)>, of: Map<String, Value>) -> bool {
    &&& forall|k: int| 0 <= k < all.len() ==> of.contains_key(*(#[trigger] all[k]).0) && of[*all[k].0] == *all[k].1
    &&& forall|name: String| #[trigger] of.contains_key(name) ==> exists|k: int| 0 <= k < all.len() && *(#[trigger] all[k]).0 == name
    &&& walks_ordered(all)
}

proof fn names_walk(all: Seq<(&String, &Value)>, of: BTreeMap<String, Value>)
    requires
        map_inv(of),
        forall|k: int| 0 <= k < all.len() ==> #[trigger] of@.contains_key(*all[k].0) && of@[*all[k].0] == *all[k].1,
        forall|name: String| #[trigger] of@.contains_key(name) ==> all.contains((&name, &of@[name])),
        increasing_seq(all.map_values(|kv: (&String, &Value)| *kv.0)),
    ensures walks(all, of@),
{
    reveal(map_inv);
    reveal(walks_ordered);
    texts_are_ordered();
    texts_compare_by_their_bytes();
    let names = all.map_values(|kv: (&String, &Value)| *kv.0);
    axiom_increasing_seq_meaning(names);
    assert forall|k: int| 0 <= k < all.len() implies of@.contains_key(*(#[trigger] all[k]).0) && of@[*all[k].0] == *all[k].1 by {
        let _ = of@.contains_key(*all[k].0);
    }
    assert forall|name: String| #[trigger] of@.contains_key(name) implies
        exists|k: int| 0 <= k < all.len() && *(#[trigger] all[k]).0 == name by {
        let k = choose|k: int| 0 <= k < all.len() && all[k] == (&name, &of@[name]);
        assert(*all[k].0 == name);
    }
    assert forall|a: int, b: int| 0 <= a < b < all.len() implies
        lex::before(encode_utf8((#[trigger] all[a]).0@), encode_utf8((#[trigger] all[b]).0@)) by {
        assert(names[a] == *all[a].0 && names[b] == *all[b].0);
        assert(names[a].cmp_spec(&names[b]) == core::cmp::Ordering::Less);
    }
}

pub(crate) proof fn one_text(a: Seq<char>, b: Seq<char>)
    requires encode_utf8(a) == encode_utf8(b),
    ensures a == b,
{
    encode_utf8_decode_utf8(a);
    encode_utf8_decode_utf8(b);
}

/// A map that was built by the order of its names holds one key for a text.
pub(crate) proof fn one_key(of: BTreeMap<String, Value>, a: String, b: String)
    requires map_inv(of), of@.contains_key(a), of@.contains_key(b), a@ == b@,
    ensures a == b,
{
    reveal(map_inv);
    texts_are_ordered();
    assert(a.cmp_spec(&b) == core::cmp::Ordering::Equal);
}

/// Whether some part stands under `name`.
pub(crate) open spec fn holds(parts: Seq<(Seq<u8>, Said)>, name: Seq<u8>) -> bool {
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
    reveal(ascends);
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

pub(crate) proof fn one_listing(a: Seq<(Seq<u8>, Said)>, b: Seq<(Seq<u8>, Said)>)
    requires
        ascends(a), ascends(b),
        forall|i: int| 0 <= i < a.len() ==> holds(b, (#[trigger] a[i]).0),
        forall|i: int| 0 <= i < b.len() ==> holds(a, (#[trigger] b[i]).0),
    ensures a.len() == b.len(), forall|i: int| 0 <= i < a.len() ==> (#[trigger] a[i]).0 == b[i].0,
{
    reveal(ascends);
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

/// What is said of a value is one thing.
pub(crate) proof fn one_reading(s: Said, t: Said, value: Value, one_nan: bool)
    requires means(s, value, one_nan), means(t, value, one_nan), sound(value),
    ensures s == t,
    decreases s,
{
    match (s, t, value) {
        (Said::Numbers(one), Said::Numbers(other), Value::Vector(of)) => {
            assert forall|i: int| 0 <= i < one.len() implies one[i] == other[i] by {
                assert(one[i] == shown32(of[i].raw(), one_nan));
            }
            assert(one =~= other);
        },
        (Said::List(one), Said::List(other), Value::List(of)) => {
            assert forall|i: int| 0 <= i < one.len() implies one[i] == other[i] by {
                assert(means(one[i], of[i], one_nan) && means(other[i], of[i], one_nan) && sound(of[i]));
                one_reading(one[i], other[i], of[i], one_nan);
            }
            assert(one =~= other);
        },
        (Said::Struct(one), Said::Struct(other), Value::Struct(of)) => {
            struct_columns_sound(of);
            one_reading_of_fields(one, other, of, one_nan);
        },
        _ => {},
    }
}

pub(crate) proof fn one_reading_of_fields(
    one: Seq<(Seq<u8>, Said)>, other: Seq<(Seq<u8>, Said)>, of: BTreeMap<String, Value>, one_nan: bool,
)
    requires fields_mean(one, of, one_nan), fields_mean(other, of, one_nan), columns_sound(of),
    ensures one == other,
    decreases one,
{
    columns_map_inv(of);
    names_listed(one, other, of, one_nan);
    names_listed(other, one, of, one_nan);
    one_listing(one, other);
    assert forall|i: int| 0 <= i < one.len() implies one[i] == other[i] by {
        assert(one[i].0 == other[i].0);
        let name = choose|name: String| #[trigger] of@.contains_key(name) && one[i].0 == encode_utf8(name@)
            && means(one[i].1, of@[name], one_nan);
        let same = choose|same: String| #[trigger] of@.contains_key(same) && other[i].0 == encode_utf8(same@)
            && means(other[i].1, of@[same], one_nan);
        one_text(name@, same@);
        one_key(of, name, same);
        column_is_sound(of, name);
        one_reading(one[i].1, other[i].1, of@[name], one_nan);
    }
    assert(one =~= other);
}

/// Every name of one listing of a map stands in another.
proof fn names_listed(one: Seq<(Seq<u8>, Said)>, other: Seq<(Seq<u8>, Said)>, of: BTreeMap<String, Value>, one_nan: bool)
    requires fields_mean(one, of, one_nan), fields_mean(other, of, one_nan),
    ensures forall|i: int| 0 <= i < one.len() ==> holds(other, (#[trigger] one[i]).0),
{
    assert forall|i: int| 0 <= i < one.len() implies holds(other, (#[trigger] one[i]).0) by {
        let name = choose|name: String| #[trigger] of@.contains_key(name) && one[i].0 == encode_utf8(name@)
            && means(one[i].1, of@[name], one_nan);
        field_present(other, of, name);
        let j = choose|j: int| 0 <= j < other.len() && (#[trigger] other[j]).0 == encode_utf8(name@);
        assert(other[j].0 == one[i].0);
    }
}

proof fn numbers_take(numbers: Seq<u32>, upto: nat)
    ensures numbers_code(numbers, upto).len() == 4 * upto,
    decreases upto,
{
    if upto > 0 { numbers_take(numbers, (upto - 1) as nat); }
}

/// What is said of a value has as many bytes as its kind needs.
proof fn what_a_value_needs(said: Said, value: Value, one_nan: bool)
    requires means(said, value, one_nan),
    ensures code(said).len() >= least(value),
{
    match (said, value) {
        (Said::Word { .. }, Value::Decimal { unscaled, .. }) => { signed_bytes::sixteen_bytes(unscaled); },
        (Said::Numbers(numbers), _) => { numbers_take(numbers, numbers.len()); },
        _ => {},
    }
}

/// A frame that has less room than the kind of a value needs has none for the value, and at the last level there is none for
/// a list or a struct.
proof fn no_room_below_the_least(used: nat, value: Value, nesting: nat, one_nan: bool)
    ensures
        used + least(value) > u64::MAX ==> !room(used, value, nesting, one_nan),
        nesting == 0 && (value is List || value is Struct) ==> !room(used, value, nesting, one_nan),
{
    assert forall|said: Said| #[trigger] means(said, value, one_nan) implies code(said).len() >= least(value) by {
        what_a_value_needs(said, value, one_nan);
    }
}

/// The first values of a list have no more bytes than all of them.
proof fn list_code_grows(parts: Seq<Said>, from: nat, to: nat)
    requires from <= to <= parts.len(),
    ensures list_code(parts, from).len() <= list_code(parts, to).len(),
    decreases to,
{
    if from < to { list_code_grows(parts, from, (to - 1) as nat); }
}

proof fn fields_code_grows(parts: Seq<(Seq<u8>, Said)>, from: nat, to: nat)
    requires from <= to <= parts.len(),
    ensures fields_code(parts, from).len() <= fields_code(parts, to).len(),
    decreases to,
{
    if from < to { fields_code_grows(parts, from, (to - 1) as nat); }
}

/// What was written of a value is nested as deep as there was room for.
proof fn what_was_written_is_within(used: nat, said: Said, value: Value, nesting: nat, one_nan: bool)
    requires means(said, value, one_nan), sound(value), room(used, value, nesting, one_nan),
    ensures within(said, nesting),
{
    let other = choose|other: Said| #[trigger] means(other, value, one_nan) && formed(other) && within(other, nesting)
        && used + code(other).len() <= u64::MAX;
    one_reading(said, other, value, one_nan);
}

/// Where a list has room, so has each of its values behind those before it.
proof fn room_for_the_next(used: nat, value: Value, items: Vec<Value>, parts: Seq<Said>, nesting: nat, one_nan: bool)
    requires
        value == Value::List(items), sound(value), parts.len() < items.len(),
        forall|i: int| 0 <= i < parts.len() ==> means(#[trigger] parts[i], items[i], one_nan),
        room(used, value, nesting + 1, one_nan),
    ensures room(used + 9 + list_code(parts, parts.len()).len(), items[parts.len() as int], nesting, one_nan),
{
    let said = choose|said: Said| #[trigger] means(said, value, one_nan) && formed(said) && within(said, nesting + 1)
        && used + code(said).len() <= u64::MAX;
    let (all, at) = (said->List_0, parts.len());
    assert forall|i: int| 0 <= i < at implies #[trigger] parts[i] == all[i] by {
        assert(means(all[i], items[i], one_nan) && sound(items[i]));
        one_reading(parts[i], all[i], items[i], one_nan);
    }
    list_code_kept(parts, all, at);
    list_code_grows(all, at + 1, all.len());
    let next = all[at as int];
    assert(means(next, items[at as int], one_nan) && formed(next) && within(next, nesting));
    assert(list_code(all, at + 1) == list_code(all, at) + code(next));
}

/// Where a struct has room, so have its named values behind its tag.
proof fn room_for_the_fields(used: nat, value: Value, of: BTreeMap<String, Value>, nesting: nat, one_nan: bool)
    requires value == Value::Struct(of), room(used, value, nesting + 1, one_nan),
    ensures room_fields(used + 1, of, nesting, one_nan),
{
    let said = choose|said: Said| #[trigger] means(said, value, one_nan) && formed(said) && within(said, nesting + 1)
        && used + code(said).len() <= u64::MAX;
    let parts = said->Struct_0;
    assert(fields_mean(parts, of, one_nan) && fields_formed(parts) && fields_within(parts, nesting));
    assert(code(said) == seq![STRUCT] + fields_block(parts));
}

/// Whether `part` is what a walk met: a name, and what is said of the value under it.
pub open spec fn read_at(part: (Seq<u8>, Said), met: (&String, &Value), one_nan: bool) -> bool {
    part.0 == encode_utf8(met.0@) && means(part.1, *met.1, one_nan)
}

/// What is said of named values follows the walk of their map.
proof fn fields_are_walked(parts: Seq<(Seq<u8>, Said)>, of: BTreeMap<String, Value>, all: Seq<(&String, &Value)>, one_nan: bool)
    requires fields_mean(parts, of, one_nan), columns_sound(of), walks(all, of@),
    ensures parts.len() == all.len(), forall|i: int| 0 <= i < parts.len() ==> read_at(#[trigger] parts[i], all[i], one_nan),
{
    let names = Seq::new(all.len(), |i: int| (encode_utf8(all[i].0@), Said::List(Seq::empty())));
    assert(ascends(names)) by { reveal(ascends); reveal(walks_ordered); }
    assert forall|i: int| 0 <= i < parts.len() implies holds(names, (#[trigger] parts[i]).0) by {
        let name = choose|name: String| #[trigger] of@.contains_key(name) && parts[i].0 == encode_utf8(name@)
            && means(parts[i].1, of@[name], one_nan);
        let k = choose|k: int| 0 <= k < all.len() && *(#[trigger] all[k]).0 == name;
        assert(names[k].0 == parts[i].0);
    }
    assert forall|i: int| 0 <= i < names.len() implies holds(parts, (#[trigger] names[i]).0) by {
        assert(of@.contains_key(*all[i].0));
        field_present(parts, of, *all[i].0);
        let j = choose|j: int| 0 <= j < parts.len() && (#[trigger] parts[j]).0 == encode_utf8(all[i].0@);
        assert(parts[j].0 == names[i].0);
    }
    one_listing(parts, names);
    columns_map_inv(of);
    assert forall|i: int| 0 <= i < parts.len() implies read_at(#[trigger] parts[i], all[i], one_nan) by {
        assert(parts[i].0 == names[i].0);
        let name = choose|name: String| #[trigger] of@.contains_key(name) && parts[i].0 == encode_utf8(name@)
            && means(parts[i].1, of@[name], one_nan);
        assert(of@.contains_key(*all[i].0) && of@[*all[i].0] == *all[i].1);
        one_text(name@, all[i].0@);
        one_key(of, name, *all[i].0);
    }
}

/// Where named values have room, so has each name and its value behind those before it.
proof fn room_for_the_next_name(
    used: nat, of: BTreeMap<String, Value>, all: Seq<(&String, &Value)>, parts: Seq<(Seq<u8>, Said)>, nesting: nat, one_nan: bool,
)
    requires
        columns_sound(of), walks(all, of@), parts.len() < all.len(),
        forall|i: int| 0 <= i < parts.len() ==> read_at(#[trigger] parts[i], all[i], one_nan),
        room_fields(used, of, nesting, one_nan),
    ensures
        room(
            used + 8 + fields_code(parts, parts.len()).len() + block(encode_utf8(all[parts.len() as int].0@)).len(),
            *all[parts.len() as int].1, nesting, one_nan,
        ),
{
    let whole = choose|whole: Seq<(Seq<u8>, Said)>| #[trigger] fields_mean(whole, of, one_nan) && fields_formed(whole)
        && fields_within(whole, nesting) && used + fields_block(whole).len() <= u64::MAX;
    let at = parts.len();
    fields_are_walked(whole, of, all, one_nan);
    assert forall|i: int| 0 <= i < at implies #[trigger] parts[i] == whole[i] by {
        assert(read_at(whole[i], all[i], one_nan));
        assert(of@.contains_key(*all[i].0) && of@[*all[i].0] == *all[i].1);
        column_is_sound(of, *all[i].0);
        one_reading(parts[i].1, whole[i].1, *all[i].1, one_nan);
    }
    fields_code_kept(parts, whole, at);
    fields_code_grows(whole, at + 1, whole.len());
    let next = whole[at as int];
    assert(read_at(next, all[at as int], one_nan) && formed(next.1) && within(next.1, nesting));
    assert(fields_code(whole, at + 1) == fields_code(whole, at) + (block(next.0) + code(next.1)));
}

}

/// The bytes of the columns of a row, with one NaN: they tell apart what the order of [`Value`] tells apart. No reader opens
/// them, so nesting has no bound here that a value reaches. Only bytes that no memory holds have no answer.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires columns_sound(*columns),
    ensures
        out is Some == room_fields(0, *columns, usize::MAX as nat, true),
        out matches Some(bytes) ==> exists|parts: Seq<(Seq<u8>, Said)>| #[trigger] fields_mean(parts, *columns, true)
            && fields_formed(parts) && bytes@ == fields_block(parts),
))]
pub(crate) fn shown_columns(columns: &BTreeMap<String, Value>) -> Option<Vec<u8>> {
    let mut frame = Frame::keeping();
    put_fields(&mut frame, columns, usize::MAX, true)?;
    let bytes = frame.into_bytes();
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        let parts = choose|parts: Seq<(Seq<u8>, Said)>| #[trigger] fields_mean(parts, *columns, true) && fields_formed(parts)
            && bytes@ == Seq::<u8>::empty() + fields_block(parts);
        assert(Seq::<u8>::empty() + fields_block(parts) =~= fields_block(parts));
    }
    Some(bytes)
}

/// The bytes of one value, with one NaN: they tell apart what the order of [`Value`] tells apart. No reader opens them.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires sound(*value),
    ensures
        out is Some == room(0, *value, usize::MAX as nat, true),
        out matches Some(bytes) ==> exists|said: Said| #[trigger] means(said, *value, true) && formed(said)
            && bytes@ == code(said),
))]
pub(crate) fn shown_value(value: &Value) -> Option<Vec<u8>> {
    let mut frame = Frame::keeping();
    put_value(&mut frame, value, usize::MAX, true)?;
    let bytes = frame.into_bytes();
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        let said = choose|said: Said| #[trigger] means(said, *value, true) && formed(said)
            && bytes@ == Seq::<u8>::empty() + code(said);
        assert(Seq::<u8>::empty() + code(said) =~= code(said));
    }
    Some(bytes)
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires old(frame).exact(),
    ensures
        out is Some == (old(frame).used() + 1 <= u64::MAX),
        out is Some ==> adds(*old(frame), *final(frame), seq![if set { 1u8 } else { 0u8 }]),
))]
pub(super) fn put_flag(frame: &mut Frame, set: bool) -> Option<()> {
    let flag = [if set { 1u8 } else { 0u8 }];
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(flag@ =~= seq![if set { 1u8 } else { 0u8 }]); }
    frame.put(&flag)
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires old(frame).exact(),
    ensures
        out is Some == (old(frame).used() + 8 <= u64::MAX),
        out is Some ==> adds(*old(frame), *final(frame), counted(count as nat)),
))]
pub(super) fn put_count(frame: &mut Frame, count: usize) -> Option<()> { frame.put(&big_endian::encode(count as u64)) }

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires old(frame).exact(),
    ensures
        out is Some == (old(frame).used() + 8 + bytes@.len() <= u64::MAX),
        out is Some ==> adds(*old(frame), *final(frame), block(bytes@)),
))]
pub(super) fn put_bytes(frame: &mut Frame, bytes: &[u8]) -> Option<()> {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost before = *frame; }
    put_count(frame, bytes.len())?;
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost between = *frame; }
    frame.put(bytes)?;
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { adds_both(before, between, *frame, counted(bytes@.len()), bytes@); }
    Some(())
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == shown64(bits, one_nan)))]
fn number(bits: u64, one_nan: bool) -> u64 { if one_nan { float_bits::canonical(bits) } else { bits } }

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == shown32(bits, one_nan)))]
fn component(bits: u32, one_nan: bool) -> u32 {
    if one_nan && bits & 0x7fff_ffff > 0x7f80_0000 { 0x7fc0_0000 } else { bits }
}

/// The length and components of a vector, each in four bytes.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verifier::spinoff_prover)]
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires old(frame).exact(),
    ensures
        out is Some == (old(frame).used() + 8 + 4 * items@.len() <= u64::MAX),
        out is Some ==> {
            let numbers = Seq::new(items@.len(), |i: int| shown32(items@[i].raw(), one_nan));
            adds(*old(frame), *final(frame), counted(items@.len()) + numbers_code(numbers, numbers.len()))
        },
))]
fn put_vector(frame: &mut Frame, items: &[F32], one_nan: bool) -> Option<()> {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost tagged = *frame; }
    put_count(frame, items.len())?;
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! {
        let ghost numbers = Seq::new(items@.len(), |i: int| shown32(items@[i].raw(), one_nan));
        let ghost count = counted(items@.len());
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(count + numbers_code(numbers, 0) =~= count); }
    let mut at: usize = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            tagged == *old(frame),
            count == counted(items@.len()),
            count.len() == 8,
            at <= items.len(),
            numbers.len() == items.len(),
            numbers_code(numbers, at as nat).len() == 4 * at,
            forall|i: int| 0 <= i < numbers.len() ==> #[trigger] numbers[i] == shown32(items@[i].raw(), one_nan),
            adds(tagged, *frame, count + numbers_code(numbers, at as nat)),
        decreases items.len() - at,
    ))]
    while at < items.len() {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! { let ghost between = *frame; }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { numbers_take(numbers, at as nat); }
        frame.put(&big_endian::encode32(component(items[at].bits(), one_nan)))?;
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            let (written, next) = (numbers_code(numbers, at as nat), big_endian::bytes32(numbers[at as int]));
            adds_both(tagged, between, *frame, count + written, next);
            assert((count + written) + next =~= count + numbers_code(numbers, (at + 1) as nat));
        }
        at += 1;
    }
    Some(())
}

/// Append one value. Lists and structs may stand in one another `nesting` deep. `one_nan` writes every NaN as one, and
/// otherwise each keeps its bits. A deeper value has no answer, nor has one for whose bytes the count has no room, and what
/// the frame then holds means nothing. Every other value is written.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verifier::spinoff_prover)]
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verifier::rlimit(80))]
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires old(frame).exact(), sound(*value),
    ensures
        out is Some == room(old(frame).used() as nat, *value, nesting as nat, one_nan),
        out is Some ==> wrote(*old(frame), *final(frame), *value, one_nan),
    decreases *value,
))]
pub(super) fn put_value(frame: &mut Frame, value: &Value, nesting: usize, one_nan: bool) -> Option<()> {
    let tag = [match value {
        Value::Null => NULL,
        Value::Bool(_) => BOOL,
        Value::Int64(_) => INT64,
        Value::Float64(_) => FLOAT64,
        Value::Timestamp(_) => TIMESTAMP,
        Value::Decimal { .. } => DECIMAL,
        Value::Point { .. } => POINT,
        Value::Utf8(_) => UTF8,
        Value::Binary(_) => BINARY,
        Value::Id(_) => ID,
        Value::Geometry(_) => GEOMETRY,
        Value::Vector(_) => VECTOR,
        Value::List(_) => LIST,
        Value::Struct(_) => STRUCT,
    }];
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost before = *frame; let ghost kind = tag[0]; }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert(tag@ =~= seq![kind]);
        no_room_below_the_least(before.used() as nat, *value, nesting as nat, one_nan);
        if let Value::Decimal { unscaled, .. } = *value { signed_bytes::sixteen_bytes(unscaled); }
    }
    frame.put(&tag)?;
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost tagged = *frame; }
    match value {
        Value::Null => {
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                adds_nothing(tagged);
                let word = Seq::<u8>::empty();
                tag_and_rest(before, tagged, *frame, *value, nesting, one_nan, Said::Word { tag: kind, word }, kind, word);
            }
        }
        Value::Bool(flag) => {
            put_flag(frame, *flag)?;
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                let word = seq![if *flag { 1u8 } else { 0u8 }];
                tag_and_rest(before, tagged, *frame, *value, nesting, one_nan, Said::Word { tag: kind, word }, kind, word);
            }
        }
        Value::Int64(number) | Value::Timestamp(number) => {
            frame.put(&big_endian::encode(*number as u64))?;
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                let word = big_endian::bytes(*number as u64);
                tag_and_rest(before, tagged, *frame, *value, nesting, one_nan, Said::Word { tag: kind, word }, kind, word);
            }
        }
        Value::Float64(held) => {
            frame.put(&big_endian::encode(number(held.bits(), one_nan)))?;
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                let word = big_endian::bytes(shown64(held.raw(), one_nan));
                tag_and_rest(before, tagged, *frame, *value, nesting, one_nan, Said::Word { tag: kind, word }, kind, word);
            }
        }
        Value::Decimal { scale, unscaled } => {
            let digits = *unscaled as u128;
            let places = [*scale];
            frame.put(&places)?;
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof_decl! { let ghost scaled = *frame; }
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! { assert(places@ =~= seq![*scale]); }
            frame.put(&big_endian::encode((digits >> 64) as u64))?;
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof_decl! { let ghost halved = *frame; }
            frame.put(&big_endian::encode(digits as u64))?;
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                adds_both(scaled, halved, *frame, big_endian::bytes((digits >> 64) as u64), big_endian::bytes(digits as u64));
                adds_both(tagged, scaled, *frame, seq![*scale], signed_bytes::bytes(*unscaled));
                let word = seq![*scale] + signed_bytes::bytes(*unscaled);
                tag_and_rest(before, tagged, *frame, *value, nesting, one_nan, Said::Word { tag: kind, word }, kind, word);
            }
        }
        Value::Point { lon, lat } => {
            frame.put(&big_endian::encode(number(lon.bits(), one_nan)))?;
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof_decl! { let ghost halved = *frame; }
            frame.put(&big_endian::encode(number(lat.bits(), one_nan)))?;
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                let (east, north) = (big_endian::bytes(shown64(lon.raw(), one_nan)), big_endian::bytes(shown64(lat.raw(), one_nan)));
                adds_both(tagged, halved, *frame, east, north);
                tag_and_rest(before, tagged, *frame, *value, nesting, one_nan, Said::Word { tag: kind, word: east + north }, kind, east + north);
            }
        }
        Value::Utf8(text) => {
            let bytes = text.as_str().as_bytes();
            put_bytes(frame, bytes)?;
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                assert(bytes@ == encode_utf8(text@));
                tag_and_rest(before, tagged, *frame, *value, nesting, one_nan, Said::Text { tag: kind, text: bytes@ }, kind, block(bytes@));
            }
        }
        Value::Binary(bytes) | Value::Id(bytes) | Value::Geometry(bytes) => {
            put_bytes(frame, bytes.as_slice())?;
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                tag_and_rest(before, tagged, *frame, *value, nesting, one_nan, Said::Text { tag: kind, text: bytes@ }, kind, block(bytes@));
            }
        }
        Value::Vector(items) => {
            put_vector(frame, items.as_slice(), one_nan)?;
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                let numbers = Seq::new(items@.len(), |i: int| shown32(items[i].raw(), one_nan));
                let rest = counted(items@.len()) + numbers_code(numbers, numbers.len());
                tag_and_rest(before, tagged, *frame, *value, nesting, one_nan, Said::Numbers(numbers), kind, rest);
            }
        }
        Value::List(items) => {
            let inner = nesting.checked_sub(1)?;
            put_count(frame, items.len())?;
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof_decl! {
                let ghost count = counted(items@.len());
                let ghost mut parts: Seq<Said> = Seq::empty();
            }
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                assert(count + list_code(parts, 0) =~= count);
                assert(decreases_to!(*value => *items));
            }
            let mut at: usize = 0;
            #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
                invariant
                    *value == Value::List(*items),
                    decreases_to!(*value => *items),
                    sound(*value),
                    forall|i: int| 0 <= i < items.len() ==> sound(#[trigger] items[i]),
                    before.used() == old(frame).used(),
                    tagged.used() == before.used() + 1,
                    inner + 1 == nesting,
                    count.len() == 8,
                    at <= items.len(),
                    parts.len() == at,
                    forall|i: int| 0 <= i < parts.len() ==> means(#[trigger] parts[i], items[i], one_nan) && formed(parts[i])
                        && within(parts[i], inner as nat),
                    adds(tagged, *frame, count + list_code(parts, at as nat)),
                decreases items.len() - at,
            ))]
            while at < items.len() {
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof_decl! { let ghost between = *frame; }
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    assert(decreases_to!(*value => *items));
                    assert(decreases_to!(*items => items[at as int]));
                    assert(sound(items[at as int]));
                    if room(before.used() as nat, *value, nesting as nat, one_nan) {
                        room_for_the_next(before.used() as nat, *value, *items, parts, inner as nat, one_nan);
                    }
                }
                put_value(frame, &items[at], inner, one_nan)?;
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    let said = choose|said: Said| #[trigger] means(said, items[at as int], one_nan) && formed(said)
                        && adds(between, *frame, code(said));
                    what_was_written_is_within(between.used() as nat, said, items[at as int], inner as nat, one_nan);
                    let longer = parts.push(said);
                    list_code_kept(parts, longer, at as nat);
                    let written = list_code(parts, at as nat);
                    adds_both(tagged, between, *frame, count + written, code(said));
                    assert((count + written) + code(said) =~= count + list_code(longer, (at + 1) as nat));
                    assert forall|i: int| 0 <= i < longer.len() implies
                        means(#[trigger] longer[i], items[i], one_nan) && formed(longer[i]) && within(longer[i], inner as nat) by {
                        if i < at { assert(longer[i] == parts[i]); }
                    }
                    parts = longer;
                }
                at += 1;
            }
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                let rest = count + list_code(parts, parts.len());
                assert(within(Said::List(parts), nesting as nat));
                tag_and_rest(before, tagged, *frame, *value, nesting, one_nan, Said::List(parts), kind, rest);
            }
        }
        Value::Struct(fields) => {
            let inner = nesting.checked_sub(1)?;
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                struct_columns_sound(*fields);
                if room(before.used() as nat, *value, nesting as nat, one_nan) {
                    room_for_the_fields(before.used() as nat, *value, *fields, inner as nat, one_nan);
                }
            }
            put_fields(frame, fields, inner, one_nan)?;
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                let parts = choose|parts: Seq<(Seq<u8>, Said)>| #[trigger] fields_mean(parts, *fields, one_nan)
                    && fields_formed(parts) && adds(tagged, *frame, fields_block(parts));
                let other = choose|other: Seq<(Seq<u8>, Said)>| #[trigger] fields_mean(other, *fields, one_nan)
                    && fields_formed(other) && fields_within(other, inner as nat)
                    && tagged.used() + fields_block(other).len() <= u64::MAX;
                one_reading_of_fields(parts, other, *fields, one_nan);
                assert(within(Said::Struct(parts), nesting as nat));
                tag_and_rest(before, tagged, *frame, *value, nesting, one_nan, Said::Struct(parts), kind, fields_block(parts));
            }
        }
    }
    Some(())
}

/// Append how many values stand under a name, and each behind its name.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verifier::spinoff_prover)]
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires old(frame).exact(), columns_sound(*fields),
    ensures
        out is Some == room_fields(old(frame).used() as nat, *fields, nesting as nat, one_nan),
        out is Some ==> wrote_fields(*old(frame), *final(frame), *fields, one_nan),
    decreases *fields,
))]
fn put_fields(frame: &mut Frame, fields: &BTreeMap<String, Value>, nesting: usize, one_nan: bool) -> Option<()> {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { texts_are_ordered(); columns_map_inv(*fields); assert(btree_map_inv(fields)) by { reveal(map_inv); } }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost before = *frame; let ghost mut parts: Seq<(Seq<u8>, Said)> = Seq::empty(); }
    put_count(frame, fields.len())?;
    let entries = fields.iter();
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost all = entries.remaining(); let ghost count = counted(all.len()); }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        names_walk(all, *fields);
        assert(before.used() + 8 <= u64::MAX);
        assert(count + fields_code(parts, 0) =~= count);
    }
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(iter =>
        invariant
            iter.seq() == all,
            walks(all, fields@),
            columns_sound(*fields),
            before.used() == old(frame).used(),
            count.len() == 8,
            parts.len() == iter.index@,
            forall|i: int| 0 <= i < parts.len() ==> {
                &&& read_at(#[trigger] parts[i], all[i], one_nan)
                &&& parts[i].0.len() <= u64::MAX
                &&& formed(parts[i].1)
                &&& within(parts[i].1, nesting as nat)
            },
            adds(before, *frame, count + fields_code(parts, parts.len())),
    ))]
    for (name, value) in entries {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! { let ghost started = *frame; }
        let text = name.as_str().as_bytes();
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert(all[iter.index@ as int] == (name, value));
            assert(text@ == encode_utf8(name@));
            if room_fields(before.used() as nat, *fields, nesting as nat, one_nan) {
                room_for_the_next_name(before.used() as nat, *fields, all, parts, nesting as nat, one_nan);
            }
        }
        put_bytes(frame, text)?;
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! { let ghost named = *frame; }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert(fields@.contains_key(*name) && fields@[*name] == *value);
            column_is_sound(*fields, *name);
            assert(decreases_to!(*fields => fields@));
            assert(decreases_to!(fields@ => fields@[*name]));
        }
        put_value(frame, value, nesting, one_nan)?;
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            let said = choose|said: Said| #[trigger] means(said, *value, one_nan) && formed(said) && adds(named, *frame, code(said));
            what_was_written_is_within(named.used() as nat, said, *value, nesting as nat, one_nan);
            let (written, next) = (fields_code(parts, parts.len()), block(text@) + code(said));
            let longer = parts.push((text@, said));
            fields_code_kept(parts, longer, parts.len());
            adds_both(started, named, *frame, block(text@), code(said));
            adds_both(before, started, *frame, count + written, next);
            assert((count + written) + next =~= count + fields_code(longer, longer.len()));
            assert forall|i: int| 0 <= i < longer.len() implies {
                &&& read_at(#[trigger] longer[i], all[i], one_nan)
                &&& longer[i].0.len() <= u64::MAX
                &&& formed(longer[i].1)
                &&& within(longer[i].1, nesting as nat)
            } by {
                if i < parts.len() { assert(longer[i] == parts[i]); }
            }
            parts = longer;
        }
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert(ascends(parts)) by {
            reveal(ascends);
            reveal(walks_ordered);
            assert forall|a: int, b: int| 0 <= a < b < parts.len() implies
                lex::before((#[trigger] parts[a]).0, (#[trigger] parts[b]).0) by {
                assert(lex::before(encode_utf8(all[a].0@), encode_utf8(all[b].0@)));
            }
        }
        assert forall|i: int| 0 <= i < parts.len() implies exists|name: String| #[trigger] fields@.contains_key(name)
            && (#[trigger] parts[i]).0 == encode_utf8(name@) && means(parts[i].1, fields@[name], one_nan) by {
            assert(fields@.contains_key(*all[i].0));
        }
        assert(fields_cover(parts, *fields)) by {
            reveal(fields_cover);
            assert forall|name: String| #[trigger] fields@.contains_key(name) implies
                exists|i: int| 0 <= i < parts.len() && (#[trigger] parts[i]).0 == encode_utf8(name@) by {
                let k = choose|k: int| 0 <= k < all.len() && *(#[trigger] all[k]).0 == name;
                assert(parts[k].0 == encode_utf8(name@));
            }
        }
        assert(fields_mean(parts, *fields, one_nan));
    }
    Some(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{F32, F64};

    /// The order of values is derived, and no proof reads it. So this compares it with the bytes.
    #[test]
    fn two_values_have_the_same_bytes_exactly_where_they_are_equal() {
        let quiet = f64::from_bits(0x7ff8_0000_0000_1234);
        let negative = f64::from_bits(0xfff0_0000_0000_0001);
        let mut values = vec![Value::Null, Value::Bool(false), Value::Bool(true)];
        for number in [0, 1, -1, i64::MIN, i64::MAX] { values.extend([Value::Int64(number), Value::Timestamp(number)]); }
        for number in [0.0, -0.0, 1.0, f64::INFINITY, f64::NAN, quiet, negative] {
            values.push(Value::Float64(F64(number)));
            values.push(Value::Point { lon: F64(number), lat: F64(0.0) });
            values.push(Value::Point { lon: F64(0.0), lat: F64(number) });
        }
        for number in [0.0, -0.0, 1.0, f32::NAN, f32::from_bits(0xff80_0001), f32::from_bits(0x7fc0_1234)] {
            values.extend([Value::Vector(vec![F32(number)]), Value::Vector(vec![F32(number); 2])]);
        }
        for (scale, unscaled) in [(0, 5), (1, 50), (0, 50), (0, -5), (2, i128::from(u64::MAX) + 1)] {
            values.push(Value::Decimal { scale, unscaled });
        }
        for text in ["", "\0", "a", "ab", "\u{e9}"] {
            let bytes = text.as_bytes().to_vec();
            values.extend([Value::Utf8(text.into()), Value::Binary(bytes.clone()), Value::Id(bytes.clone()), Value::Geometry(bytes)]);
        }
        values.extend([Value::List(vec![]), Value::Vector(vec![]), Value::Struct(BTreeMap::new())]);
        for inner in values.clone() {
            values.push(Value::List(vec![inner.clone()]));
            values.push(Value::List(vec![inner.clone(), Value::Null]));
            values.push(Value::Struct([("a".to_owned(), inner.clone())].into()));
            values.push(Value::Struct([("b".to_owned(), inner.clone())].into()));
            values.push(Value::Struct([("a".to_owned(), Value::Null), ("b".to_owned(), inner)].into()));
        }
        let row = |value: &Value| BTreeMap::from([("v".to_owned(), value.clone())]);
        let bytes: Vec<_> = values.iter().map(|value| shown_columns(&row(value)).unwrap()).collect();
        for (one, shown) in values.iter().zip(&bytes) {
            for (other, other_shown) in values.iter().zip(&bytes) {
                assert_eq!(one == other, shown == other_shown, "{one:?} {other:?}");
            }
        }
    }
}
