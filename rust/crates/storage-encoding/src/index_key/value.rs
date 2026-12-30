//! What an index reads from a row, the scalar that a key holds of it, and what a reader of a key gives back.

#![allow(unexpected_cfgs)]

use std::borrow::Cow;

use super::field::{Scalar, append_scalar};
#[cfg(verus_keep_ghost)]
use super::field::{Key, code, key};
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, utf8::encode_utf8};

/// One column value an index reads from a row version, borrowed from whichever row representation holds it.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Clone)))]
pub enum FieldValue<'a> {
    Null,
    Bool(bool),
    Int64(i64),
    Float64(f64),
    /// The unscaled coefficient of a declared fixed-scale measure.
    Decimal(i128),
    Utf8(&'a str),
    Binary(&'a [u8]),
    /// Microseconds since the Unix epoch, UTC.
    Timestamp(i64),
    /// A reference to a row's `_id`.
    Id(&'a [u8]),
    Vector(Cow<'a, [f32]>),
    /// A WGS84 point, longitude then latitude in degrees.
    Point { lon: f64, lat: f64 },
    /// A WGS84 XY geometry as its canonical WKB.
    Geometry(&'a [u8]),
    /// A list or struct: no index keys it.
    Composite,
}

/// An owned scalar decoded from an ordered index key.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Clone)))]
pub enum OrderedField {
    Null,
    Bool(bool),
    Int64(i64),
    Float64(f64),
    Utf8(String),
    Binary(Vec<u8>),
    Timestamp(i64),
    Id(Vec<u8>),
}

#[cfg(verus_keep_ghost)]
verus! {

/// What a key holds of `value` where `word` is the word of its float. `None` for a value that no ordered key holds.
pub open spec fn key_with(value: FieldValue<'_>, word: u64) -> Option<Key> {
    match value {
        FieldValue::Null => Some(Key::Null),
        FieldValue::Bool(flag) => Some(Key::Bool(flag)),
        FieldValue::Int64(number) => Some(Key::Int64(number)),
        FieldValue::Float64(_) => Some(Key::Float64(word)),
        FieldValue::Utf8(text) => Some(Key::Utf8(encode_utf8(text@))),
        FieldValue::Binary(bytes) => Some(Key::Binary(bytes@)),
        FieldValue::Timestamp(micros) => Some(Key::Timestamp(micros)),
        FieldValue::Id(bytes) => Some(Key::Id(bytes@)),
        FieldValue::Decimal(_) | FieldValue::Vector(_) | FieldValue::Point { .. } | FieldValue::Geometry(_)
            | FieldValue::Composite => None,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl FieldValue<'_> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self is Null)))]
    pub fn is_null(&self) -> bool { matches!(self, Self::Null) }
}

/// The scalar that a key holds of `value`, with the word that `float_word` gives its float.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|float: f64| #[trigger] call_requires(float_word, (float,)),
    ensures
        out is Some <==> key_with(*value, 0) is Some,
        *value matches FieldValue::Float64(float) ==>
            (out matches Some(Scalar::Float64(word)) && call_ensures(float_word, (float,), word)),
        !(*value is Float64) ==> (out matches Some(scalar) ==> key_with(*value, 0) == Some(key(scalar))),
))]
pub(super) fn scalar<'a>(value: &FieldValue<'a>, float_word: impl FnOnce(f64) -> u64) -> Option<Scalar<'a>> {
    match value {
        FieldValue::Null => Some(Scalar::Null),
        FieldValue::Bool(flag) => Some(Scalar::Bool(*flag)),
        FieldValue::Int64(number) => Some(Scalar::Int64(*number)),
        FieldValue::Float64(float) => Some(Scalar::Float64(float_word(*float))),
        FieldValue::Utf8(text) => Some(Scalar::Utf8(text.as_bytes())),
        FieldValue::Binary(bytes) => Some(Scalar::Binary(bytes)),
        FieldValue::Timestamp(micros) => Some(Scalar::Timestamp(*micros)),
        FieldValue::Id(bytes) => Some(Scalar::Id(bytes)),
        FieldValue::Decimal(_) | FieldValue::Vector(_) | FieldValue::Point { .. } | FieldValue::Geometry(_)
            | FieldValue::Composite => None,
    }
}

/// Appends the encoding of `scalar`, or nothing where there is none.
#[cfg_attr(verus_keep_ghost, verus_spec(appended =>
    ensures
        appended == (scalar is Some),
        scalar matches Some(held) ==> final(out)@ == old(out)@ + code(key(held)),
        scalar is None ==> final(out)@ == old(out)@,
))]
pub(super) fn append_field(scalar: Option<Scalar<'_>>, out: &mut Vec<u8>) -> bool {
    let Some(scalar) = scalar else { return false };
    match scalar {
        Scalar::Utf8(bytes) | Scalar::Binary(bytes) | Scalar::Id(bytes) => out.reserve(bytes.len().saturating_add(3)),
        _ => {}
    }
    append_scalar(scalar, out);
    true
}
