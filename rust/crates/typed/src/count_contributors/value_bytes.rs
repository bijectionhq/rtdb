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
use vstd::{prelude::*, std_specs::{btree::*, iter::IteratorSpec}, utf8::encode_utf8};

use super::frame::Frame;
use crate::model::Value;

pub(super) const NULL: u8 = 0;
pub(super) const BOOL: u8 = 1;
pub(super) const INT64: u8 = 2;
pub(super) const FLOAT64: u8 = 3;
pub(super) const TIMESTAMP: u8 = 4;
pub(super) const DECIMAL: u8 = 5;
pub(super) const POINT: u8 = 6;
pub(super) const UTF8: u8 = 7;
pub(super) const BINARY: u8 = 8;
pub(super) const ID: u8 = 9;
pub(super) const GEOMETRY: u8 = 10;
pub(super) const VECTOR: u8 = 11;
pub(super) const LIST: u8 = 12;
pub(super) const STRUCT: u8 = 13;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

broadcast use {vstd::map::axiom_map_index_decreases, axiom_btree_map_decreases};

/// What the bytes of a value say.
pub(crate) enum Said {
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
pub(crate) open spec fn width(tag: u8) -> Option<nat> {
    if tag == NULL { Some(0) }
    else if tag == BOOL { Some(1) }
    else if tag == INT64 || tag == FLOAT64 || tag == TIMESTAMP { Some(8) }
    else if tag == DECIMAL { Some(17) }
    else if tag == POINT { Some(16) }
    else { None }
}

/// Whether every tag is one of its kind, and every length fits in the word that is written of it.
pub(crate) open spec fn formed(said: Said) -> bool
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

pub(crate) open spec fn fields_formed(parts: Seq<(Seq<u8>, Said)>) -> bool
    decreases parts,
{
    &&& parts.len() <= u64::MAX
    &&& forall|i: int| 0 <= i < parts.len() ==> (#[trigger] parts[i]).0.len() <= u64::MAX && formed(parts[i].1)
}

pub(crate) open spec fn counted(count: nat) -> Seq<u8> { big_endian::bytes(count as u64) }

/// A string of bytes behind its length.
pub(crate) open spec fn block(text: Seq<u8>) -> Seq<u8> { counted(text.len()) + text }

pub(crate) open spec fn code(said: Said) -> Seq<u8>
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
pub(crate) open spec fn numbers_code(numbers: Seq<u32>, upto: nat) -> Seq<u8>
    decreases upto,
{
    if upto == 0 { Seq::empty() } else { numbers_code(numbers, (upto - 1) as nat) + big_endian::bytes32(numbers[upto - 1]) }
}

/// The bytes of the first `upto` values of a list.
pub(crate) open spec fn list_code(parts: Seq<Said>, upto: nat) -> Seq<u8>
    decreases parts, upto,
{
    if upto == 0 || upto > parts.len() { Seq::empty() }
    else { list_code(parts, (upto - 1) as nat) + code(parts[upto - 1]) }
}

/// The bytes of the first `upto` named values.
pub(crate) open spec fn fields_code(parts: Seq<(Seq<u8>, Said)>, upto: nat) -> Seq<u8>
    decreases parts, upto,
{
    if upto == 0 || upto > parts.len() { Seq::empty() }
    else { fields_code(parts, (upto - 1) as nat) + (block(parts[upto - 1].0) + code(parts[upto - 1].1)) }
}

/// The bytes of named values: how many, and each behind its name.
pub(crate) open spec fn fields_block(parts: Seq<(Seq<u8>, Said)>) -> Seq<u8> { counted(parts.len()) + fields_code(parts, parts.len()) }

pub(crate) open spec fn nan32(bits: u32) -> bool { bits & 0x7fff_ffff > 0x7f80_0000 }

/// The bits that are written of a number: its own, or those of the one NaN.
pub(crate) open spec fn shown64(bits: u64, one_nan: bool) -> u64 { if one_nan { float_bits::canonical_of(bits) } else { bits } }

pub(crate) open spec fn shown32(bits: u32, one_nan: bool) -> u32 { if one_nan && nan32(bits) { 0x7fc0_0000 } else { bits } }

/// Whether each name stands before the next, by its bytes.
pub(crate) open spec fn ascends(parts: Seq<(Seq<u8>, Said)>) -> bool {
    forall|a: int, b: int| 0 <= a < b < parts.len() ==> lex::before((#[trigger] parts[a]).0, (#[trigger] parts[b]).0)
}

/// Whether `said` is what `value` holds. `one_nan` says that every NaN is one.
pub(crate) open spec fn means(said: Said, value: Value, one_nan: bool) -> bool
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

/// Whether `parts` are the named values of `of`: each name once, in the order of the bytes, and no other.
pub(crate) open spec fn fields_mean(parts: Seq<(Seq<u8>, Said)>, of: BTreeMap<String, Value>, one_nan: bool) -> bool
    decreases parts,
{
    &&& ascends(parts)
    &&& forall|i: int| 0 <= i < parts.len() ==> exists|name: String| #[trigger] of@.contains_key(name)
        && (#[trigger] parts[i]).0 == encode_utf8(name@) && means(parts[i].1, of@[name], one_nan)
    &&& forall|name: String| #[trigger] of@.contains_key(name) ==>
        exists|i: int| 0 <= i < parts.len() && (#[trigger] parts[i]).0 == encode_utf8(name@)
}

/// Whether each map within a value was built by the order of its names.
pub(crate) open spec fn sound(value: Value) -> bool
    decreases value,
{
    match value {
        Value::List(of) => forall|i: int| 0 <= i < of.len() ==> sound(#[trigger] of[i]),
        Value::Struct(of) => {
            &&& btree_map_inv(&of)
            &&& forall|name: String| #[trigger] of@.contains_key(name) ==> sound(of@[name])
        },
        _ => true,
    }
}

pub(crate) open spec fn columns_sound(of: BTreeMap<String, Value>) -> bool {
    &&& btree_map_inv(&of)
    &&& forall|name: String| #[trigger] of@.contains_key(name) ==> sound(of@[name])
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
proof fn tag_and_rest(before: Frame, tagged: Frame, after: Frame, value: Value, one_nan: bool, said: Said, tag: u8, rest: Seq<u8>)
    requires
        adds(before, tagged, seq![tag]),
        adds(tagged, after, rest),
        means(said, value, one_nan),
        formed(said),
        code(said) == seq![tag] + rest,
    ensures wrote(before, after, value, one_nan),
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

/// Whether a walk of a map meets each of its names once, in the order of the bytes.
pub(crate) open spec fn walks(all: Seq<(&String, &Value)>, of: Map<String, Value>) -> bool {
    &&& forall|k: int| 0 <= k < all.len() ==> of.contains_key(*(#[trigger] all[k]).0) && of[*all[k].0] == *all[k].1
    &&& forall|name: String| #[trigger] of.contains_key(name) ==> exists|k: int| 0 <= k < all.len() && *(#[trigger] all[k]).0 == name
    &&& forall|a: int, b: int| 0 <= a < b < all.len() ==>
        lex::before(encode_utf8((#[trigger] all[a]).0@), encode_utf8((#[trigger] all[b]).0@))
}

proof fn names_walk(all: Seq<(&String, &Value)>, of: BTreeMap<String, Value>)
    requires
        btree_map_inv(&of),
        forall|k: int| 0 <= k < all.len() ==> #[trigger] of@.contains_key(*all[k].0) && of@[*all[k].0] == *all[k].1,
        forall|name: String| #[trigger] of@.contains_key(name) ==> all.contains((&name, &of@[name])),
        increasing_seq(all.map_values(|kv: (&String, &Value)| *kv.0)),
    ensures walks(all, of@),
{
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

}

/// The bytes of the columns of a row, with one NaN: they tell apart what the order of [`Value`] tells apart. No reader opens
/// them, so nesting has no bound here. Only bytes that no memory holds have no answer.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires columns_sound(*columns),
    ensures out matches Some(bytes) ==> exists|parts: Seq<(Seq<u8>, Said)>| #[trigger] fields_mean(parts, *columns, true)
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
    ensures out matches Some(bytes) ==> exists|said: Said| #[trigger] means(said, *value, true) && formed(said)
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
    ensures out is Some ==> adds(*old(frame), *final(frame), seq![if set { 1u8 } else { 0u8 }]),
))]
pub(super) fn put_flag(frame: &mut Frame, set: bool) -> Option<()> {
    let flag = [if set { 1u8 } else { 0u8 }];
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(flag@ =~= seq![if set { 1u8 } else { 0u8 }]); }
    frame.put(&flag)
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires old(frame).exact(),
    ensures out is Some ==> adds(*old(frame), *final(frame), counted(count as nat)),
))]
pub(super) fn put_count(frame: &mut Frame, count: usize) -> Option<()> { frame.put(&big_endian::encode(count as u64)) }

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires old(frame).exact(),
    ensures out is Some ==> adds(*old(frame), *final(frame), block(bytes@)),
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

/// Append one value. Lists and structs may stand in one another `nesting` deep. `one_nan` writes every NaN as one, and
/// otherwise each keeps its bits.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires old(frame).exact(), sound(*value),
    ensures out is Some ==> wrote(*old(frame), *final(frame), *value, one_nan),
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
    proof! { assert(tag@ =~= seq![kind]); }
    frame.put(&tag)?;
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost tagged = *frame; }
    match value {
        Value::Null => {
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                adds_nothing(tagged);
                let word = Seq::<u8>::empty();
                tag_and_rest(before, tagged, *frame, *value, one_nan, Said::Word { tag: kind, word }, kind, word);
            }
        }
        Value::Bool(flag) => {
            put_flag(frame, *flag)?;
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                let word = seq![if *flag { 1u8 } else { 0u8 }];
                tag_and_rest(before, tagged, *frame, *value, one_nan, Said::Word { tag: kind, word }, kind, word);
            }
        }
        Value::Int64(number) | Value::Timestamp(number) => {
            frame.put(&big_endian::encode(*number as u64))?;
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                let word = big_endian::bytes(*number as u64);
                tag_and_rest(before, tagged, *frame, *value, one_nan, Said::Word { tag: kind, word }, kind, word);
            }
        }
        Value::Float64(held) => {
            frame.put(&big_endian::encode(number(held.bits(), one_nan)))?;
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                let word = big_endian::bytes(shown64(held.raw(), one_nan));
                tag_and_rest(before, tagged, *frame, *value, one_nan, Said::Word { tag: kind, word }, kind, word);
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
                tag_and_rest(before, tagged, *frame, *value, one_nan, Said::Word { tag: kind, word }, kind, word);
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
                tag_and_rest(before, tagged, *frame, *value, one_nan, Said::Word { tag: kind, word: east + north }, kind, east + north);
            }
        }
        Value::Utf8(text) => {
            let bytes = text.as_str().as_bytes();
            put_bytes(frame, bytes)?;
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                assert(bytes@ == encode_utf8(text@));
                tag_and_rest(before, tagged, *frame, *value, one_nan, Said::Text { tag: kind, text: bytes@ }, kind, block(bytes@));
            }
        }
        Value::Binary(bytes) | Value::Id(bytes) | Value::Geometry(bytes) => {
            put_bytes(frame, bytes.as_slice())?;
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                tag_and_rest(before, tagged, *frame, *value, one_nan, Said::Text { tag: kind, text: bytes@ }, kind, block(bytes@));
            }
        }
        Value::Vector(items) => {
            put_count(frame, items.len())?;
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof_decl! {
                let ghost numbers = Seq::new(items@.len(), |i: int| shown32(items[i].raw(), one_nan));
                let ghost count = counted(items@.len());
            }
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! { assert(count + numbers_code(numbers, 0) =~= count); }
            let mut at: usize = 0;
            #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
                invariant
                    at <= items.len(),
                    numbers.len() == items.len(),
                    forall|i: int| 0 <= i < numbers.len() ==> #[trigger] numbers[i] == shown32(items[i].raw(), one_nan),
                    adds(tagged, *frame, count + numbers_code(numbers, at as nat)),
                decreases items.len() - at,
            ))]
            while at < items.len() {
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof_decl! { let ghost between = *frame; }
                frame.put(&big_endian::encode32(component(items[at].bits(), one_nan)))?;
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    let (written, next) = (numbers_code(numbers, at as nat), big_endian::bytes32(numbers[at as int]));
                    adds_both(tagged, between, *frame, count + written, next);
                    assert((count + written) + next =~= count + numbers_code(numbers, (at + 1) as nat));
                }
                at += 1;
            }
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                let rest = count + numbers_code(numbers, numbers.len());
                tag_and_rest(before, tagged, *frame, *value, one_nan, Said::Numbers(numbers), kind, rest);
            }
        }
        Value::List(items) => {
            let nesting = nesting.checked_sub(1)?;
            put_count(frame, items.len())?;
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof_decl! {
                let ghost count = counted(items@.len());
                let ghost mut parts: Seq<Said> = Seq::empty();
            }
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! { assert(count + list_code(parts, 0) =~= count); }
            let mut at: usize = 0;
            #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
                invariant
                    *value == Value::List(*items),
                    sound(*value),
                    at <= items.len(),
                    parts.len() == at,
                    forall|i: int| 0 <= i < parts.len() ==> means(#[trigger] parts[i], items[i], one_nan) && formed(parts[i]),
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
                }
                put_value(frame, &items[at], nesting, one_nan)?;
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    let said = choose|said: Said| #[trigger] means(said, items[at as int], one_nan) && formed(said)
                        && adds(between, *frame, code(said));
                    let longer = parts.push(said);
                    list_code_kept(parts, longer, at as nat);
                    let written = list_code(parts, at as nat);
                    adds_both(tagged, between, *frame, count + written, code(said));
                    assert((count + written) + code(said) =~= count + list_code(longer, (at + 1) as nat));
                    assert forall|i: int| 0 <= i < longer.len() implies
                        means(#[trigger] longer[i], items[i], one_nan) && formed(longer[i]) by {
                        if i < at { assert(longer[i] == parts[i]); }
                    }
                    parts = longer;
                }
                at += 1;
            }
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                let rest = count + list_code(parts, parts.len());
                tag_and_rest(before, tagged, *frame, *value, one_nan, Said::List(parts), kind, rest);
            }
        }
        Value::Struct(fields) => {
            let nesting = nesting.checked_sub(1)?;
            put_fields(frame, fields, nesting, one_nan)?;
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                let parts = choose|parts: Seq<(Seq<u8>, Said)>| #[trigger] fields_mean(parts, *fields, one_nan)
                    && fields_formed(parts) && adds(tagged, *frame, fields_block(parts));
                tag_and_rest(before, tagged, *frame, *value, one_nan, Said::Struct(parts), kind, fields_block(parts));
            }
        }
    }
    Some(())
}

/// Append how many values stand under a name, and each behind its name.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires old(frame).exact(), columns_sound(*fields),
    ensures out is Some ==> wrote_fields(*old(frame), *final(frame), *fields, one_nan),
    decreases *fields,
))]
fn put_fields(frame: &mut Frame, fields: &BTreeMap<String, Value>, nesting: usize, one_nan: bool) -> Option<()> {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { texts_are_ordered(); }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost before = *frame; let ghost mut parts: Seq<(Seq<u8>, Said)> = Seq::empty(); }
    put_count(frame, fields.len())?;
    let entries = fields.iter();
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost all = entries.remaining(); let ghost count = counted(all.len()); }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        names_walk(all, *fields);
        assert(count + fields_code(parts, 0) =~= count);
    }
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(iter =>
        invariant
            iter.seq() == all,
            walks(all, fields@),
            columns_sound(*fields),
            parts.len() == iter.index@,
            forall|i: int| 0 <= i < parts.len() ==> {
                &&& (#[trigger] parts[i]).0 == encode_utf8(all[i].0@)
                &&& parts[i].0.len() <= u64::MAX
                &&& means(parts[i].1, *all[i].1, one_nan)
                &&& formed(parts[i].1)
            },
            adds(before, *frame, count + fields_code(parts, parts.len())),
    ))]
    for (name, value) in entries {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! { let ghost started = *frame; }
        let text = name.as_str().as_bytes();
        put_bytes(frame, text)?;
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! { let ghost named = *frame; }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert(all[iter.index@ as int] == (name, value));
            assert(fields@.contains_key(*name) && fields@[*name] == *value);
            assert(decreases_to!(*fields => fields@));
            assert(decreases_to!(fields@ => fields@[*name]));
        }
        put_value(frame, value, nesting, one_nan)?;
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            let said = choose|said: Said| #[trigger] means(said, *value, one_nan) && formed(said) && adds(named, *frame, code(said));
            let (written, next) = (fields_code(parts, parts.len()), block(text@) + code(said));
            let longer = parts.push((text@, said));
            fields_code_kept(parts, longer, parts.len());
            adds_both(started, named, *frame, block(text@), code(said));
            adds_both(before, started, *frame, count + written, next);
            assert((count + written) + next =~= count + fields_code(longer, longer.len()));
            assert forall|i: int| 0 <= i < longer.len() implies {
                &&& (#[trigger] longer[i]).0 == encode_utf8(all[i].0@)
                &&& longer[i].0.len() <= u64::MAX
                &&& means(longer[i].1, *all[i].1, one_nan)
                &&& formed(longer[i].1)
            } by {
                if i < parts.len() { assert(longer[i] == parts[i]); }
            }
            parts = longer;
        }
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert forall|a: int, b: int| 0 <= a < b < parts.len() implies
            lex::before((#[trigger] parts[a]).0, (#[trigger] parts[b]).0) by {
            assert(lex::before(encode_utf8(all[a].0@), encode_utf8(all[b].0@)));
        }
        assert forall|i: int| 0 <= i < parts.len() implies exists|name: String| #[trigger] fields@.contains_key(name)
            && (#[trigger] parts[i]).0 == encode_utf8(name@) && means(parts[i].1, fields@[name], one_nan) by {
            assert(fields@.contains_key(*all[i].0));
        }
        assert forall|name: String| #[trigger] fields@.contains_key(name) implies
            exists|i: int| 0 <= i < parts.len() && (#[trigger] parts[i]).0 == encode_utf8(name@) by {
            let k = choose|k: int| 0 <= k < all.len() && *(#[trigger] all[k]).0 == name;
            assert(parts[k].0 == encode_utf8(name@));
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
