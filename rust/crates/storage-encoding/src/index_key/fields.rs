//! Reads the first value of a key back ([`super::field`]), and refuses every key that does not start with one.
//!
//! A float is read as its order word and a text as its bytes. [`Held::read`] makes the value that a caller gets.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use super::field::{Key, code, tag, wide_bytes, wide_spec};
#[cfg(verus_keep_ghost)]
use rtdb_value::signed_word::signed_spec;
#[cfg(verus_keep_ghost)]
use super::component::{component_is_its_form, component_of, component_read_back};
use rtdb_value::signed_word::split_instant;
use super::{component::{skip_ordered_component, split_ordered_component}, value::OrderedField};
use rtdb_value::big_endian;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A value of a key as its bytes hold it: a float as its word, and a text that may be no UTF-8.
pub enum Held {
    Null,
    Bool(bool),
    Int64(i64),
    Float64(u64),
    Utf8(Vec<u8>),
    Binary(Vec<u8>),
    Timestamp(i64),
    Id(Vec<u8>),
}

/// A value only a SQL row's key holds. No typed column has one.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum WideField {
    Int128(i128),
    Decimal(u8, u8, i128),
    Day(i64),
    Unordered,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn held_key(held: Held) -> Key {
    match held {
        Held::Null => Key::Null,
        Held::Bool(flag) => Key::Bool(flag),
        Held::Int64(number) => Key::Int64(number),
        Held::Float64(word) => Key::Float64(word),
        Held::Utf8(text) => Key::Utf8(text@),
        Held::Binary(bytes) => Key::Binary(bytes@),
        Held::Timestamp(micros) => Key::Timestamp(micros),
        Held::Id(bytes) => Key::Id(bytes@),
    }
}

pub open spec fn wide_key(field: WideField) -> Key {
    match field {
        WideField::Int128(number) => Key::Int128(number),
        WideField::Decimal(precision, scale, coefficient) => Key::Decimal(precision, scale, coefficient),
        WideField::Day(day) => Key::Day(day),
        WideField::Unordered => Key::Unordered,
    }
}

/// The number that the first eight bytes hold.
pub open spec fn number_of(data: Seq<u8>) -> i64 { (big_endian::value(data) ^ 0x8000_0000_0000_0000u64) as i64 }

/// The number that two words hold, the high one first.
pub open spec fn joined(high: u64, low: u64) -> i128 {
    ((((high as u128) << 64u128) | low as u128) ^ 0x8000_0000_0000_0000_0000_0000_0000_0000u128) as i128
}

/// The number that the first sixteen bytes hold.
pub open spec fn wide_of(data: Seq<u8>) -> i128 { joined(big_endian::value(data), big_endian::value(data.skip(8))) }

/// The value that `key` starts with, and what follows it.
pub open spec fn field_of(key: Seq<u8>) -> Option<(Key, Seq<u8>)> {
    let rest = key.skip(1);
    if key.len() == 0 {
        None
    } else if key[0] == 1 {
        Some((Key::Null, rest))
    } else if key[0] == 2 {
        if rest.len() > 0 && rest[0] <= 1 { Some((Key::Bool(rest[0] == 1), rest.skip(1))) } else { None }
    } else if key[0] == 3 {
        if rest.len() >= 8 { Some((Key::Int64(number_of(rest)), rest.skip(8))) } else { None }
    } else if key[0] == 4 {
        if rest.len() >= 8 { Some((Key::Float64(big_endian::value(rest)), rest.skip(8))) } else { None }
    } else if key[0] == 5 {
        match component_of(rest) { Some((bytes, more)) => Some((Key::Utf8(bytes), more)), None => None }
    } else if key[0] == 6 {
        match component_of(rest) { Some((bytes, more)) => Some((Key::Binary(bytes), more)), None => None }
    } else if key[0] == 7 {
        if rest.len() >= 8 { Some((Key::Timestamp(number_of(rest)), rest.skip(8))) } else { None }
    } else if key[0] == 8 {
        match component_of(rest) { Some((bytes, more)) => Some((Key::Id(bytes), more)), None => None }
    } else if key[0] == 9 {
        if rest.len() >= 16 { Some((Key::Int128(wide_of(rest)), rest.skip(16))) } else { None }
    } else if key[0] == 10 {
        if rest.len() >= 18 {
            Some((Key::Decimal(rest[0], rest[1], wide_of(rest.skip(2))), rest.skip(18)))
        } else {
            None
        }
    } else if key[0] == 11 {
        if rest.len() >= 8 { Some((Key::Day(number_of(rest)), rest.skip(8))) } else { None }
    } else if key[0] == 12 {
        Some((Key::Unordered, rest))
    } else {
        None
    }
}

/// A word is read back, whatever follows it.
pub proof fn word_read(word: u64, rest: Seq<u8>)
    ensures
        big_endian::value(big_endian::bytes(word) + rest) == word,
        (big_endian::bytes(word) + rest).skip(8) == rest,
{
    let (bytes, data) = (big_endian::bytes(word), big_endian::bytes(word) + rest);
    big_endian::value_bytes(word);
    assert(data[0] == bytes[0] && data[1] == bytes[1] && data[2] == bytes[2] && data[3] == bytes[3]
        && data[4] == bytes[4] && data[5] == bytes[5] && data[6] == bytes[6] && data[7] == bytes[7]);
    assert(data.skip(8) =~= rest);
}

pub proof fn number_read(number: i64, rest: Seq<u8>)
    ensures
        number_of(big_endian::bytes(signed_spec(number)) + rest) == number,
        (big_endian::bytes(signed_spec(number)) + rest).skip(8) == rest,
{
    word_read(signed_spec(number), rest);
    assert((((number as u64) ^ 0x8000_0000_0000_0000u64) ^ 0x8000_0000_0000_0000u64) as i64 == number) by (bit_vector);
}

pub proof fn wide_read(number: i128, rest: Seq<u8>)
    ensures
        wide_of(wide_bytes(number) + rest) == number,
        (wide_bytes(number) + rest).skip(16) == rest,
{
    let word = wide_spec(number);
    let (high, low) = ((word >> 64u128) as u64, word as u64);
    let data = wide_bytes(number) + rest;
    assert(data =~= big_endian::bytes(high) + (big_endian::bytes(low) + rest));
    word_read(high, big_endian::bytes(low) + rest);
    word_read(low, rest);
    assert(((((word >> 64u128) as u64) as u128) << 64u128) | (word as u64) as u128 == word) by (bit_vector);
    assert((((number as u128) ^ 0x8000_0000_0000_0000_0000_0000_0000_0000u128)
        ^ 0x8000_0000_0000_0000_0000_0000_0000_0000u128) as i128 == number) by (bit_vector);
    assert(data.skip(16) =~= rest);
}

/// The bytes that a number was read from are its own.
pub proof fn number_is_its_bytes(data: Seq<u8>)
    requires data.len() >= 8,
    ensures big_endian::bytes(signed_spec(number_of(data))) + data.skip(8) == data,
{
    let word = big_endian::value(data);
    assert((((word ^ 0x8000_0000_0000_0000u64) as i64) as u64) ^ 0x8000_0000_0000_0000u64 == word) by (bit_vector);
    big_endian::bytes_value(data);
    assert(data.take(8) + data.skip(8) =~= data);
}

pub proof fn wide_is_its_bytes(data: Seq<u8>)
    requires data.len() >= 16,
    ensures wide_bytes(wide_of(data)) + data.skip(16) == data,
{
    let (high, low) = (big_endian::value(data), big_endian::value(data.skip(8)));
    let number = joined(high, low);
    let word = wide_spec(number);
    assert((word >> 64u128) as u64 == high && word as u64 == low) by (bit_vector)
        requires
            word == (number as u128) ^ 0x8000_0000_0000_0000_0000_0000_0000_0000u128,
            number == ((((high as u128) << 64u128) | low as u128) ^ 0x8000_0000_0000_0000_0000_0000_0000_0000u128) as i128;
    big_endian::bytes_value(data);
    big_endian::bytes_value(data.skip(8));
    assert(data.take(8) + data.skip(8).take(8) + data.skip(16) =~= data);
}

/// Every value is read back from its encoding, whatever follows it.
pub proof fn field_read_back(key: Key, rest: Seq<u8>)
    ensures field_of(code(key) + rest) == Some((key, rest)),
{
    let data = code(key) + rest;
    let body = super::field::body(key);
    assert(data[0] == tag(key));
    assert(data.skip(1) =~= body + rest);
    match key {
        Key::Null | Key::Unordered => { assert(body + rest =~= rest); },
        Key::Bool(_) => { assert((body + rest).skip(1) =~= rest); },
        Key::Int64(number) | Key::Timestamp(number) | Key::Day(number) => { number_read(number, rest); },
        Key::Float64(word) => { word_read(word, rest); },
        Key::Utf8(bytes) | Key::Binary(bytes) | Key::Id(bytes) => { component_read_back(bytes, rest); },
        Key::Int128(number) => { wide_read(number, rest); },
        Key::Decimal(precision, scale, coefficient) => {
            wide_read(coefficient, rest);
            let after = body + rest;
            assert(after[0] == precision && after[1] == scale);
            assert(after.skip(2) =~= wide_bytes(coefficient) + rest);
            assert(after.skip(18) =~= rest);
        },
    }
}

/// What is read is what was written: a key that starts with no encoding is refused.
pub proof fn field_is_its_code(data: Seq<u8>)
    ensures field_of(data) matches Some((key, rest)) ==> data == code(key) + rest,
{
    if field_of(data) is Some {
        let (key, more) = field_of(data).unwrap();
        let rest = data.skip(1);
        let body = super::field::body(key);
        match key {
            Key::Null | Key::Unordered => { assert(rest =~= body + more); },
            Key::Bool(flag) => {
                assert(rest[0] == if flag { 1u8 } else { 0u8 });
                assert(rest =~= body + more);
            },
            Key::Int64(_) | Key::Timestamp(_) | Key::Day(_) => { number_is_its_bytes(rest); },
            Key::Float64(_) => {
                big_endian::bytes_value(rest);
                assert(rest =~= body + more);
            },
            Key::Utf8(_) | Key::Binary(_) | Key::Id(_) => { component_is_its_form(rest); },
            Key::Int128(_) => { wide_is_its_bytes(rest); },
            Key::Decimal(_, _, coefficient) => {
                wide_is_its_bytes(rest.skip(2));
                assert(rest.skip(2).skip(16) =~= more);
                assert(rest =~= seq![rest[0], rest[1]] + rest.skip(2));
                assert(rest =~= body + more);
            },
        }
        assert(data =~= seq![data[0]] + rest);
        assert(data =~= code(key) + more);
    }
}

} // verus!

/// Reads the first value of a typed key, and the bytes after it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some((held, rest)) ==> field_of(key@) == Some((held_key(held), rest@)),
        out is None ==> (field_of(key@) matches Some((other, _)) ==> tag(other) > 8),
))]
pub fn split_held(key: &[u8]) -> Option<(Held, &[u8])> {
    if key.is_empty() { return None; }
    let (kind, rest) = (key[0], &key[1..]);
    #[cfg(verus_keep_ghost)]
    proof! { assert(rest@ =~= key@.skip(1)); }
    match kind {
        1 => Some((Held::Null, rest)),
        2 => {
            if rest.is_empty() || rest[0] > 1 { return None; }
            let (flag, end) = (rest[0] == 1, &rest[1..]);
            #[cfg(verus_keep_ghost)]
            proof! { assert(end@ =~= rest@.skip(1)); }
            Some((Held::Bool(flag), end))
        }
        3 | 7 => {
            let Some((number, end)) = split_instant(rest) else { return None };
            #[cfg(verus_keep_ghost)]
            proof! { number_read(number, end@); }
            Some((if kind == 3 { Held::Int64(number) } else { Held::Timestamp(number) }, end))
        }
        4 => {
            let Some((word, end)) = big_endian::split(rest) else { return None };
            Some((Held::Float64(word), end))
        }
        5 | 6 | 8 => {
            let Some((bytes, end)) = split_ordered_component(rest) else { return None };
            Some((if kind == 5 { Held::Utf8(bytes) } else if kind == 6 { Held::Binary(bytes) } else { Held::Id(bytes) }, end))
        }
        _ => None,
    }
}

/// Reads a wide number, and the bytes after it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> key@.len() >= 16,
        out matches Some((number, rest)) ==> number == wide_of(key@) && rest@ == key@.skip(16),
))]
fn split_wide(key: &[u8]) -> Option<(i128, &[u8])> {
    let Some((high, after)) = big_endian::split(key) else { return None };
    let Some((low, rest)) = big_endian::split(after) else { return None };
    #[cfg(verus_keep_ghost)]
    proof! { assert(rest@ =~= key@.skip(16)); }
    Some(((((high as u128) << 64 | low as u128) ^ 0x8000_0000_0000_0000_0000_0000_0000_0000) as i128, rest))
}

/// Decodes the first value of a SQL key that no typed column has.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some((field, rest)) ==> field_of(key@) == Some((wide_key(field), rest@)),
        out is None ==> (field_of(key@) matches Some((other, _)) ==> tag(other) <= 8),
))]
pub fn split_wide_field(key: &[u8]) -> Option<(WideField, &[u8])> {
    if key.is_empty() { return None; }
    let (kind, rest) = (key[0], &key[1..]);
    #[cfg(verus_keep_ghost)]
    proof! { assert(rest@ =~= key@.skip(1)); }
    match kind {
        9 => {
            let Some((number, end)) = split_wide(rest) else { return None };
            Some((WideField::Int128(number), end))
        }
        10 => {
            if rest.len() < 2 { return None; }
            let (precision, scale, after) = (rest[0], rest[1], &rest[2..]);
            #[cfg(verus_keep_ghost)]
            proof! { assert(after@ =~= rest@.skip(2)); }
            let Some((coefficient, end)) = split_wide(after) else { return None };
            #[cfg(verus_keep_ghost)]
            proof! { assert(end@ =~= rest@.skip(18)); }
            Some((WideField::Decimal(precision, scale, coefficient), end))
        }
        11 => {
            let Some((day, end)) = split_instant(rest) else { return None };
            #[cfg(verus_keep_ghost)]
            proof! { number_read(day, end@); }
            Some((WideField::Day(day), end))
        }
        12 => Some((WideField::Unordered, rest)),
        _ => None,
    }
}

/// The bytes after one ordered value at the start of `key`. A float can have any word and a text any bytes, so this skips
/// what [`super::ordered_field`] writes and what [`super::retained_field`] writes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(rest) ==> (field_of(key@) matches Some((held, more)) && tag(held) <= 8 && more == rest@),
        out is None ==> (field_of(key@) matches Some((other, _)) ==> tag(other) > 8),
))]
pub fn skip_ordered_field(key: &[u8]) -> Option<&[u8]> {
    if key.is_empty() { return None; }
    let (kind, rest) = (key[0], &key[1..]);
    #[cfg(verus_keep_ghost)]
    proof! { assert(rest@ =~= key@.skip(1)); }
    match kind {
        1 => Some(rest),
        2 => {
            if rest.is_empty() || rest[0] > 1 { return None; }
            let end = &rest[1..];
            #[cfg(verus_keep_ghost)]
            proof! { assert(end@ =~= rest@.skip(1)); }
            Some(end)
        }
        3 | 4 | 7 => {
            if rest.len() < 8 { return None; }
            let end = &rest[8..];
            #[cfg(verus_keep_ghost)]
            proof! { assert(end@ =~= rest@.skip(8)); }
            Some(end)
        }
        5 | 6 | 8 => skip_ordered_component(rest),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Held {
    /// The value with its float and its text made by the two readers. A word or a text that its reader refuses is no value.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            forall|word: u64| #[trigger] float.requires((word,)),
            forall|bytes: Vec<u8>| #[trigger] text.requires((bytes,)),
        ensures
            match self {
                Held::Null => out == Some(OrderedField::Null),
                Held::Bool(flag) => out == Some(OrderedField::Bool(flag)),
                Held::Int64(number) => out == Some(OrderedField::Int64(number)),
                Held::Binary(bytes) => out == Some(OrderedField::Binary(bytes)),
                Held::Timestamp(micros) => out == Some(OrderedField::Timestamp(micros)),
                Held::Id(bytes) => out == Some(OrderedField::Id(bytes)),
                Held::Float64(word) => match out {
                    Some(OrderedField::Float64(number)) => float.ensures((word,), Some(number)),
                    None => float.ensures((word,), None),
                    _ => false,
                },
                Held::Utf8(bytes) => match out {
                    Some(OrderedField::Utf8(string)) => text.ensures((bytes,), Some(string)),
                    None => text.ensures((bytes,), None),
                    _ => false,
                },
            },
    ))]
    pub fn read(
        self, float: impl FnOnce(u64) -> Option<f64>, text: impl FnOnce(Vec<u8>) -> Option<String>,
    ) -> Option<OrderedField> {
        match self {
            Held::Null => Some(OrderedField::Null),
            Held::Bool(flag) => Some(OrderedField::Bool(flag)),
            Held::Int64(number) => Some(OrderedField::Int64(number)),
            Held::Float64(word) => match float(word) {
                Some(number) => Some(OrderedField::Float64(number)),
                None => None,
            },
            Held::Utf8(bytes) => match text(bytes) {
                Some(string) => Some(OrderedField::Utf8(string)),
                None => None,
            },
            Held::Binary(bytes) => Some(OrderedField::Binary(bytes)),
            Held::Timestamp(micros) => Some(OrderedField::Timestamp(micros)),
            Held::Id(bytes) => Some(OrderedField::Id(bytes)),
        }
    }
}
