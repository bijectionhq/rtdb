//! The value of a typed column, as a stored submission carries it.
//!
//! One table, [`says`], tells what a stored value means, down to the values within it. The writer is held to it, and the reader
//! answers by it. What the reader refuses means no value at all. A float keeps its bits, and the fields of a struct and the
//! columns of a row stand under their names, each once.
//!
//! `verification/verus/stored_values` mounts this file.

#![allow(unexpected_cfgs)]

use std::collections::BTreeMap;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use rtdb_typed::model::{DECIMAL_END, MAX_DECIMAL_PRECISION};
use rtdb_typed::model::{decimal_scale, Value, F32, F64};
use rtdb_value::signed_bytes;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use rtdb_value::text_order::texts_are_ordered;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::{prelude::*, std_specs::{btree::*, cmp::OrdSpec, iter::IteratorSpec}};

use rtdb_tx_contract::proto::{typed_value::{Decimal, Field, Kind, List, Point, Struct, Vector}, Empty, TypedValue};

const NO_VALUE: &str = "A tx outcome record leaves out a typed value";
const NO_KIND: &str = "A tx outcome record leaves out a typed value's kind";
const NO_COEFFICIENT: &str = "A tx outcome record's a decimal coefficient is not 16 bytes";
const NO_SCALE: &str = "A tx outcome record leaves out the scale of a decimal";
const TOO_LARGE: &str = "A decimal coefficient or scale exceeds Decimal128 precision";
const NO_LONGITUDE: &str = "A tx outcome record leaves out a point's longitude";
const NO_LATITUDE: &str = "A tx outcome record leaves out a point's latitude";
const NO_NAME: &str = "A tx outcome record leaves out a column's name";
const TWICE: &str = "A tx outcome record names one of the columns twice";

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

broadcast use {vstd::map::axiom_map_index_decreases, axiom_btree_map_decreases};

/// Whether no two of the first `upto` fields have one name.
pub open spec fn apart(fields: Vec<Field>, upto: int) -> bool {
    forall|a: int, b: int| 0 <= a < b < upto ==> (#[trigger] fields[a]).name->0@ != (#[trigger] fields[b]).name->0@
}

/// Whether a stored value means `value`.
pub open spec fn says(message: TypedValue, value: Value) -> bool
    decreases message,
{
    match (message.kind, value) {
        (Some(Kind::Null(_)), Value::Null) => true,
        (Some(Kind::Bool(a)), Value::Bool(b)) => a == b,
        (Some(Kind::Int64(a)), Value::Int64(b)) => a == b,
        (Some(Kind::Timestamp(a)), Value::Timestamp(b)) => a == b,
        (Some(Kind::Float64(bits)), Value::Float64(number)) => bits == number.word(),
        (Some(Kind::Utf8(a)), Value::Utf8(b)) => a == b,
        (Some(Kind::Binary(a)), Value::Binary(b)) => a@ == b@,
        (Some(Kind::Id(a)), Value::Id(b)) => a@ == b@,
        (Some(Kind::Geometry(a)), Value::Geometry(b)) => a@ == b@,
        (Some(Kind::Vector(stored)), Value::Vector(numbers)) => words_say(stored.components, numbers),
        (Some(Kind::Point(point)), Value::Point { lon, lat }) => point.lon == Some(lon.word()) && point.lat == Some(lat.word()),
        (Some(Kind::Decimal(stored)), Value::Decimal { scale, unscaled }) =>
            stored.unscaled@ == signed_bytes::bytes(unscaled) && stored.scale == Some(scale as u32),
        (Some(Kind::List(stored)), Value::List(of)) => {
            &&& stored.values.len() == of.len()
            &&& forall|i: int| 0 <= i < stored.values.len() ==> says(#[trigger] stored.values[i], of[i])
        },
        (Some(Kind::Struct(stored)), Value::Struct(of)) => {
            &&& apart(stored.fields, stored.fields.len() as int)
            &&& forall|i: int| 0 <= i < stored.fields.len() ==> {
                &&& (#[trigger] stored.fields[i]).name is Some
                &&& stored.fields[i].value is Some
                &&& of@.contains_key(stored.fields[i].name->0)
                &&& says(stored.fields[i].value->0, of@[stored.fields[i].name->0])
            }
            &&& forall|name: String| #[trigger] of@.contains_key(name) ==>
                exists|i: int| 0 <= i < stored.fields.len() && (#[trigger] stored.fields[i]).name == Some(name)
        },
        _ => false,
    }
}

pub open spec fn words_say(words: Vec<u32>, numbers: Vec<F32>) -> bool {
    &&& words.len() == numbers.len()
    &&& forall|i: int| 0 <= i < words.len() ==> #[trigger] words[i] == numbers[i].word()
}

/// Whether a stored field means `value` under its name.
pub open spec fn field_says(field: Field, of: BTreeMap<String, Value>) -> bool {
    &&& field.name is Some
    &&& field.value is Some
    &&& of@.contains_key(field.name->0)
    &&& says(field.value->0, of@[field.name->0])
}

/// Whether the stored fields mean `of`: each name of it once, and no other.
pub open spec fn columns_say(fields: Vec<Field>, of: BTreeMap<String, Value>) -> bool {
    &&& apart(fields, fields.len() as int)
    &&& forall|i: int| 0 <= i < fields.len() ==> field_says(#[trigger] fields[i], of)
    &&& forall|name: String| #[trigger] of@.contains_key(name) ==>
        exists|i: int| 0 <= i < fields.len() && (#[trigger] fields[i]).name == Some(name)
}

/// Whether `value` is one that a column may hold: each decimal within it has at most 38 digits, and each struct was built by
/// the order of its names, as the library builds every map.
pub open spec fn fits(value: Value) -> bool
    decreases value,
{
    match value {
        Value::Decimal { scale, unscaled } => scale <= MAX_DECIMAL_PRECISION && -DECIMAL_END < unscaled < DECIMAL_END,
        Value::List(of) => forall|i: int| 0 <= i < of.len() ==> fits(#[trigger] of[i]),
        Value::Struct(of) => {
            &&& btree_map_inv(&of)
            &&& forall|name: String| #[trigger] of@.contains_key(name) ==> fits(of@[name])
        },
        _ => true,
    }
}

pub open spec fn columns_fit(of: BTreeMap<String, Value>) -> bool {
    &&& btree_map_inv(&of)
    &&& forall|name: String| #[trigger] of@.contains_key(name) ==> fits(of@[name])
}

/// Whether a stored value means nothing that a column may hold.
pub open spec fn says_nothing(message: TypedValue) -> bool {
    forall|value: Value| fits(value) ==> !#[trigger] says(message, value)
}

/// Whether a stored field means no column that a row may have.
pub open spec fn field_says_nothing(field: Field) -> bool {
    forall|of: BTreeMap<String, Value>| columns_fit(of) ==> !#[trigger] field_says(field, of)
}

/// A walk of a map meets each of its names once.
pub open spec fn walks(all: Seq<(&String, &Value)>, of: Map<String, Value>) -> bool {
    &&& forall|k: int| 0 <= k < all.len() ==> of.contains_key(*(#[trigger] all[k]).0) && of[*all[k].0] == *all[k].1
    &&& forall|name: String| #[trigger] of.contains_key(name) ==> exists|k: int| 0 <= k < all.len() && *(#[trigger] all[k]).0 == name
    &&& forall|a: int, b: int| 0 <= a < b < all.len() ==> (#[trigger] all[a]).0@ != (#[trigger] all[b]).0@
}

proof fn names_walk(all: Seq<(&String, &Value)>, of: BTreeMap<String, Value>)
    requires
        btree_map_inv(&of),
        forall|k: int| 0 <= k < all.len() ==> #[trigger] of@.contains_key(*all[k].0) && of@[*all[k].0] == *all[k].1,
        forall|name: String| #[trigger] of@.contains_key(name) ==> all.contains((&name, &of@[name])),
        all.no_duplicates(),
    ensures walks(all, of@),
{
    texts_are_ordered();
    assert forall|k: int| 0 <= k < all.len() implies of@.contains_key(*(#[trigger] all[k]).0) && of@[*all[k].0] == *all[k].1 by {
        let _ = of@.contains_key(*all[k].0);
    }
    assert forall|name: String| #[trigger] of@.contains_key(name) implies
        exists|k: int| 0 <= k < all.len() && *(#[trigger] all[k]).0 == name by {
        let k = choose|k: int| 0 <= k < all.len() && all[k] == (&name, &of@[name]);
        assert(*all[k].0 == name);
    }
    assert forall|a: int, b: int| 0 <= a < b < all.len() implies (#[trigger] all[a]).0@ != (#[trigger] all[b]).0@ by {
        let (one, other) = (*all[a].0, *all[b].0);
        assert(of@.contains_key(one) && of@.contains_key(other));
        if one@ == other@ {
            assert(one.cmp_spec(&other) == core::cmp::Ordering::Equal);
            assert(one == other);
            assert(all[a] == all[b]);
        }
    }
}

}

/// `held` as a submission stores it.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires fits(*held),
    ensures says(out, *held),
    decreases *held,
))]
pub(crate) fn value(held: &Value) -> TypedValue {
    let kind = match held {
        Value::Null => Kind::Null(Empty {}),
        Value::Bool(flag) => Kind::Bool(*flag),
        Value::Int64(number) => Kind::Int64(*number),
        Value::Float64(number) => Kind::Float64(number.bits()),
        Value::Decimal { scale, unscaled } =>
            Kind::Decimal(Decimal { unscaled: signed_bytes::encode(*unscaled), scale: Some(*scale as u32) }),
        Value::Utf8(text) => Kind::Utf8(text.clone()),
        Value::Binary(bytes) => Kind::Binary(copied(bytes)),
        Value::Timestamp(at) => Kind::Timestamp(*at),
        Value::Id(bytes) => Kind::Id(copied(bytes)),
        Value::Vector(numbers) => Kind::Vector(Vector { components: words(numbers) }),
        Value::Point { lon, lat } => Kind::Point(Point { lon: Some(lon.bits()), lat: Some(lat.bits()) }),
        Value::Geometry(wkb) => Kind::Geometry(copied(wkb)),
        Value::List(of) => Kind::List(List { values: values(of) }),
        Value::Struct(of) => {
            let fields = columns(of);
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                assert forall|i: int| 0 <= i < fields.len() implies field_says(#[trigger] fields[i], *of) by {}
            }
            Kind::Struct(Struct { fields })
        }
    };
    TypedValue { kind: Some(kind) }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out@ == bytes@))]
fn copied(bytes: &Vec<u8>) -> Vec<u8> {
    let mut out: Vec<u8> = Vec::with_capacity(bytes.len());
    out.extend_from_slice(bytes.as_slice());
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(out@ =~= bytes@); }
    out
}

/// The bits of each number of a vector.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures words_say(out, *numbers)))]
fn words(numbers: &Vec<F32>) -> Vec<u32> {
    let mut out: Vec<u32> = Vec::with_capacity(numbers.len());
    let mut at: usize = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            at <= numbers.len(),
            out.len() == at,
            forall|i: int| 0 <= i < at ==> #[trigger] out[i] == numbers[i].word(),
        decreases numbers.len() - at,
    ))]
    while at < numbers.len() {
        out.push(numbers[at].bits());
        at += 1;
    }
    out
}

/// The number that each of these bits is.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures words_say(*words, out)))]
fn numbers(words: &Vec<u32>) -> Vec<F32> {
    let mut out: Vec<F32> = Vec::with_capacity(words.len());
    let mut at: usize = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            at <= words.len(),
            out.len() == at,
            forall|i: int| 0 <= i < at ==> #[trigger] words[i] == out[i].word(),
        decreases words.len() - at,
    ))]
    while at < words.len() {
        out.push(F32::of_bits(words[at]));
        at += 1;
    }
    out
}

/// The values of a list, each in its place.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires forall|i: int| 0 <= i < of.len() ==> fits(#[trigger] of[i]),
    ensures
        out.len() == of.len(),
        forall|i: int| 0 <= i < out.len() ==> says(#[trigger] out[i], of[i]),
    decreases *of,
))]
pub(super) fn values(of: &Vec<Value>) -> Vec<TypedValue> {
    let mut out: Vec<TypedValue> = Vec::with_capacity(of.len());
    let mut at: usize = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            at <= of.len(),
            out.len() == at,
            forall|i: int| 0 <= i < of.len() ==> fits(#[trigger] of[i]),
            forall|i: int| 0 <= i < at ==> says(#[trigger] out[i], of[i]),
        decreases of.len() - at,
    ))]
    while at < of.len() {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { assert(decreases_to!(*of => of[at as int])); }
        out.push(value(&of[at]));
        at += 1;
    }
    out
}

/// The columns of a row or the fields of a struct, in the order of their names.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires columns_fit(*of),
    ensures columns_say(out, *of),
    decreases *of,
))]
pub(super) fn columns(of: &BTreeMap<String, Value>) -> Vec<Field> {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { texts_are_ordered(); }
    let mut out: Vec<Field> = Vec::with_capacity(of.len());
    let entries = of.iter();
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost all = entries.remaining(); }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { names_walk(all, *of); }
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(iter =>
        invariant
            iter.seq() == all,
            walks(all, of@),
            columns_fit(*of),
            out.len() == iter.index@,
            forall|i: int| 0 <= i < iter.index@ ==> {
                &&& (#[trigger] out[i]).name == Some(*all[i].0)
                &&& out[i].value is Some
                &&& says(out[i].value->0, *all[i].1)
            },
    ))]
    for (name, held) in entries {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert(all[iter.index@ as int] == (name, held));
            assert(of@.contains_key(*name) && of@[*name] == *held);
            assert(decreases_to!(*of => of@));
            assert(decreases_to!(of@ => of@[*name]));
        }
        out.push(Field { name: Some(name.clone()), value: Some(value(held)) });
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert forall|i: int| 0 <= i < out.len() implies field_says(#[trigger] out[i], *of) by {
            assert(of@.contains_key(*all[i].0));
        }
        assert forall|name: String| #[trigger] of@.contains_key(name) implies
            exists|i: int| 0 <= i < out.len() && (#[trigger] out[i]).name == Some(name) by {
            let k = choose|k: int| 0 <= k < all.len() && *(#[trigger] all[k]).0 == name;
            assert(out[k].name == Some(name));
        }
    }
    out
}

/// The value that a stored one means. The text says what a refused one lacks.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        out matches Ok(value) ==> says(message, value) && fits(value),
        out is Err ==> says_nothing(message),
    decreases message,
))]
pub(super) fn value_said(message: TypedValue) -> Result<Value, &'static str> {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost whole = message; }
    let kind = match message.kind { Some(kind) => kind, None => return Err(NO_KIND) };
    match kind {
        Kind::Null(_) => Ok(Value::Null),
        Kind::Bool(flag) => Ok(Value::Bool(flag)),
        Kind::Int64(number) => Ok(Value::Int64(number)),
        Kind::Float64(bits) => Ok(Value::Float64(F64::of_bits(bits))),
        Kind::Decimal(stored) => decimal_said(stored),
        Kind::Utf8(text) => Ok(Value::Utf8(text)),
        Kind::Binary(bytes) => Ok(Value::Binary(bytes)),
        Kind::Timestamp(at) => Ok(Value::Timestamp(at)),
        Kind::Id(bytes) => Ok(Value::Id(bytes)),
        Kind::Vector(stored) => Ok(Value::Vector(numbers(&stored.components))),
        Kind::Point(point) => match (point.lon, point.lat) {
            (None, _) => Err(NO_LONGITUDE),
            (Some(_), None) => Err(NO_LATITUDE),
            (Some(lon), Some(lat)) => Ok(Value::Point { lon: F64::of_bits(lon), lat: F64::of_bits(lat) }),
        },
        Kind::Geometry(wkb) => Ok(Value::Geometry(wkb)),
        Kind::List(stored) => match values_said(stored.values) {
            Ok(of) => Ok(Value::List(of)),
            Err(lack) => {
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    let items = match whole.kind { Some(Kind::List(l)) => l.values, _ => arbitrary() };
                    let i = choose|i: int| 0 <= i < items.len() && says_nothing(#[trigger] items[i]);
                    assert forall|value: Value| fits(value) implies !#[trigger] says(whole, value) by {
                        if let Value::List(of) = value {
                            if says(whole, value) {
                                assert(fits(of[i]));
                                assert(says(items[i], of[i]));
                            }
                        }
                    }
                }
                Err(lack)
            }
        },
        Kind::Struct(stored) => match columns_said(stored.fields) {
            Ok(of) => {
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    let fields = match whole.kind { Some(Kind::Struct(s)) => s.fields, _ => arbitrary() };
                    assert forall|i: int| 0 <= i < fields.len() implies field_says(#[trigger] fields[i], of) by {}
                }
                Ok(Value::Struct(of))
            }
            Err(lack) => {
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    let fields = match whole.kind { Some(Kind::Struct(s)) => s.fields, _ => arbitrary() };
                    assert forall|value: Value| fits(value) implies !#[trigger] says(whole, value) by {
                        if let Value::Struct(of) = value {
                            if says(whole, value) {
                                assert forall|i: int| 0 <= i < fields.len() implies field_says(#[trigger] fields[i], of) by {}
                                assert(columns_fit(of));
                                assert(columns_say(fields, of));
                            }
                        }
                    }
                }
                Err(lack)
            }
        },
    }
}

/// The decimal that a stored one means. It lacks its coefficient first, then its scale.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out matches Ok(value) ==> says(TypedValue { kind: Some(Kind::Decimal(stored)) }, value) && fits(value),
    out is Err ==> says_nothing(TypedValue { kind: Some(Kind::Decimal(stored)) }),
))]
fn decimal_said(stored: Decimal) -> Result<Value, &'static str> {
    let unscaled = match signed_bytes::read(stored.unscaled.as_slice()) {
        Some(unscaled) => unscaled,
        None => {
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                let message = TypedValue { kind: Some(Kind::Decimal(stored)) };
                assert forall|value: Value| fits(value) implies !#[trigger] says(message, value) by {
                    if let Value::Decimal { scale: _, unscaled: other } = value { signed_bytes::sixteen_bytes(other); }
                }
            }
            return Err(NO_COEFFICIENT);
        }
    };
    let scale = match stored.scale { Some(scale) => scale, None => return Err(NO_SCALE) };
    match decimal_scale(unscaled, scale) {
        Some(scale) => Ok(Value::Decimal { scale, unscaled }),
        None => {
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                let message = TypedValue { kind: Some(Kind::Decimal(stored)) };
                assert forall|value: Value| fits(value) implies !#[trigger] says(message, value) by {
                    if let Value::Decimal { scale: _, unscaled: other } = value {
                        if says(message, value) { signed_bytes::one_number(other, unscaled); }
                    }
                }
            }
            Err(TOO_LARGE)
        }
    }
}

/// The values that stored ones mean, each in its place. It refuses where one of them means nothing.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        out matches Ok(of) ==> of.len() == given.len()
            && forall|i: int| 0 <= i < of.len() ==> says(given[i], #[trigger] of[i]) && fits(of[i]),
        out is Err ==> exists|i: int| 0 <= i < given.len() && says_nothing(#[trigger] given[i]),
    decreases given,
))]
pub(super) fn values_said(given: Vec<TypedValue>) -> Result<Vec<Value>, &'static str> {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost whole = given; }
    let mut of: Vec<Value> = Vec::with_capacity(given.len());
    let items = given.into_iter();
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(iter =>
        invariant
            whole == given,
            iter.seq() == whole@,
            of.len() == iter.index@,
            forall|i: int| 0 <= i < iter.index@ ==> says(whole[i], #[trigger] of[i]) && fits(of[i]),
    ))]
    for item in items {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert(item == whole[iter.index@ as int]);
            assert(decreases_to!(whole => whole[iter.index@ as int]));
        }
        match value_said(item) {
            Ok(value) => of.push(value),
            Err(lack) => {
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! { assert(says_nothing(whole[iter.index@ as int])); }
                return Err(lack);
            }
        }
    }
    Ok(of)
}

/// The columns or fields that stored ones mean, each under its name. It refuses where one of them means nothing, and where a
/// name stands twice.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        out matches Ok(of) ==> columns_say(given, of) && columns_fit(of),
        out is Err ==> forall|of: BTreeMap<String, Value>| columns_fit(of) ==> !#[trigger] columns_say(given, of),
    decreases given,
))]
pub(super) fn columns_said(given: Vec<Field>) -> Result<BTreeMap<String, Value>, &'static str> {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost whole = given; }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { texts_are_ordered(); }
    let mut of: BTreeMap<String, Value> = BTreeMap::new();
    let mut twice = false;
    let fields = given.into_iter();
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(iter =>
        invariant
            whole == given,
            iter.seq() == whole@,
            btree_map_inv(&of),
            !twice ==> {
                &&& apart(whole, iter.index@ as int)
                &&& forall|i: int| 0 <= i < iter.index@ ==> field_says(#[trigger] whole[i], of)
                &&& forall|name: String| #[trigger] of@.contains_key(name) ==> fits(of@[name])
                    && exists|i: int| 0 <= i < iter.index@ && (#[trigger] whole[i]).name == Some(name)
            },
            twice ==> !apart(whole, whole.len() as int),
    ))]
    for field in fields {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! {
            let ghost at = iter.index@ as int;
            let ghost before = of@;
        }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            texts_are_ordered();
            assert(field == whole[at]);
            assert(decreases_to!(whole => whole[at]));
        }
        let (name, held) = match column_said(field) {
            Ok(column) => column,
            Err(lack) => {
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    assert forall|of: BTreeMap<String, Value>| columns_fit(of) implies !#[trigger] columns_say(whole, of) by {
                        if columns_say(whole, of) { assert(field_says(whole[at], of)); }
                    }
                }
                return Err(lack);
            }
        };
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! {
            let ghost key = name;
            let ghost kept = held;
        }
        let replaced = of.insert(name, held);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            if !twice {
                if replaced is Some {
                    let stored = choose|stored: String| #[trigger] before.contains_key(stored)
                        && key.cmp_spec(&stored) is Equal;
                    let first = choose|i: int| 0 <= i < at && (#[trigger] whole[i]).name == Some(stored);
                    assert(whole[first].name->0@ == whole[at].name->0@);
                } else {
                    assert(of@ == before.insert(key, kept));
                    assert(whole[at].name->0 == key);
                    assert forall|i: int| 0 <= i < at implies (#[trigger] whole[i]).name->0@ != key@ && field_says(whole[i], of) by {
                        let other = whole[i].name->0;
                        assert(before.contains_key(other));
                        assert(!(key.cmp_spec(&other) is Equal));
                    }
                    assert(field_says(whole[at], of));
                    assert forall|name: String| #[trigger] of@.contains_key(name) implies fits(of@[name])
                        && exists|i: int| 0 <= i < at + 1 && (#[trigger] whole[i]).name == Some(name) by {
                        if name == key {
                            assert(whole[at].name == Some(name));
                        } else {
                            assert(before.contains_key(name));
                            let i = choose|i: int| 0 <= i < at && (#[trigger] whole[i]).name == Some(name);
                            assert(whole[i].name == Some(name));
                        }
                    }
                }
            }
        }
        if replaced.is_some() { twice = true; }
    }
    if twice { return Err(TWICE); }
    Ok(of)
}

/// The name and the value that a stored column means. It lacks its name first, then its value.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        out matches Ok((name, value)) ==> field.name == Some(name) && field.value is Some && says(field.value->0, value) && fits(value),
        out is Err ==> field_says_nothing(field),
    decreases field,
))]
fn column_said(field: Field) -> Result<(String, Value), &'static str> {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost whole = field; }
    let name = match field.name { Some(name) => name, None => return Err(NO_NAME) };
    let stored = match field.value { Some(stored) => stored, None => return Err(NO_VALUE) };
    match value_said(stored) {
        Ok(value) => Ok((name, value)),
        Err(lack) => {
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                assert forall|of: BTreeMap<String, Value>| columns_fit(of) implies !#[trigger] field_says(whole, of) by {
                    if field_says(whole, of) {
                        assert(fits(of@[whole.name->0]));
                        assert(says(whole.value->0, of@[whole.name->0]));
                    }
                }
            }
            Err(lack)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_value_within_a_value_comes_back_and_a_refused_one_says_what_it_lacks() {
        let within = Value::Struct(BTreeMap::from([
            ("amount".to_owned(), Value::Decimal { scale: 2, unscaled: -99_500 }),
            ("at".to_owned(), Value::Point { lon: F64(-0.0), lat: F64(f64::from_bits(0x7ff8_0000_0000_1234)) }),
            ("near".to_owned(), Value::List(vec![Value::Null, Value::Vector(vec![F32(1.5), F32(-0.0)])])),
        ]));
        let stored = value(&within);
        assert_eq!(value(&value_said(stored.clone()).unwrap()), stored);
        assert_eq!(value_said(stored.clone()), Ok(within));

        let refused = |spoil: fn(&mut Vec<Field>)| {
            let mut stored = stored.clone();
            let Some(Kind::Struct(fields)) = &mut stored.kind else { panic!("a struct is stored as one") };
            spoil(&mut fields.fields);
            value_said(stored).unwrap_err()
        };
        assert_eq!(refused(|fields| fields[0].name = None), NO_NAME);
        assert_eq!(refused(|fields| fields[1].value = None), NO_VALUE);
        assert_eq!(refused(|fields| fields[1].name = Some("amount".into())), TWICE);
        assert_eq!(refused(|fields| fields[2].value = Some(TypedValue { kind: None })), NO_KIND);
        for (coefficient, scale, lack) in [
            (vec![0; 15], Some(2), NO_COEFFICIENT), (vec![0; 16], None, NO_SCALE), (vec![0; 16], Some(39), TOO_LARGE), (vec![0x7f; 16], Some(0), TOO_LARGE),
        ] {
            assert_eq!(value_said(TypedValue { kind: Some(Kind::Decimal(Decimal { unscaled: coefficient, scale })) }), Err(lack));
        }
        assert_eq!(value_said(TypedValue { kind: Some(Kind::Point(Point { lon: None, lat: None })) }), Err(NO_LONGITUDE));
        assert_eq!(value_said(TypedValue { kind: Some(Kind::Point(Point { lon: Some(0), lat: None })) }), Err(NO_LATITUDE));
    }
}
