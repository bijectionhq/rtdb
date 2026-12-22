//! The specification that stands for `submit/decision/leaf.rs`. Each carrier is its bytes or its number, so each function
//! loses nothing. That the production types do the same is what the standard library and `uuid` promise.

use vstd::prelude::*;
use crate::submit::TypedValue;

verus! {

pub struct Text(pub Vec<u8>);
pub struct RowKey(pub Vec<u8>);
pub struct Double(pub u64);
pub struct Single(pub u32);
pub struct Event(pub [u8; 16]);
pub struct FenceKey(pub [u8; 32]);
pub struct Raised(pub u64);

/// A record's fields in the order of their names.
pub struct Fields(pub Vec<(Text, TypedValue)>);

pub open spec fn text_bytes(text: Text) -> Seq<u8> { text.0@ }

pub open spec fn row_key_bytes(key: RowKey) -> Seq<u8> { key.0@ }

pub open spec fn double_bits(value: Double) -> u64 { value.0 }

pub open spec fn single_bits(value: Single) -> u32 { value.0 }

pub open spec fn event_bytes(id: Event) -> Seq<u8> { id.0@ }

pub open spec fn fence_key_bytes(key: FenceKey) -> Seq<u8> { key.0@ }

pub open spec fn raised_value(value: Raised) -> u64 { value.0 }

pub open spec fn field_count(fields: Fields) -> nat { fields.0@.len() }

pub open spec fn field_name(fields: Fields, i: int) -> Text { fields.0@[i].0 }

pub open spec fn field_value(fields: Fields, i: int) -> TypedValue { fields.0@[i].1 }

pub fn text(text: &Text) -> (out: &[u8])
    ensures out@ == text_bytes(*text),
{
    text.0.as_slice()
}

pub fn row_key(key: &RowKey) -> (out: &[u8])
    ensures out@ == row_key_bytes(*key),
{
    key.0.as_slice()
}

pub fn double(value: &Double) -> (out: u64)
    ensures out == double_bits(*value),
{
    value.0
}

pub fn single(value: &Single) -> (out: u32)
    ensures out == single_bits(*value),
{
    value.0
}

pub fn event(id: &Event) -> (out: &[u8; 16])
    ensures out@ == event_bytes(*id),
{
    &id.0
}

pub fn fence_key(key: &FenceKey) -> (out: [u8; 32])
    ensures out@ == fence_key_bytes(*key),
{
    key.0
}

pub fn raised(value: &Raised) -> (out: u64)
    ensures out == raised_value(*value),
{
    value.0
}

pub fn entries(fields: &Fields) -> (out: Vec<(&Text, &TypedValue)>)
    ensures
        out@.len() == field_count(*fields),
        forall|i: int| 0 <= i < out@.len() ==> *(#[trigger] out@[i]).0 == field_name(*fields, i)
            && *out@[i].1 == field_value(*fields, i),
{
    let mut out: Vec<(&Text, &TypedValue)> = Vec::new();
    let mut i = 0usize;
    while i < fields.0.len()
        invariant
            i <= fields.0@.len(),
            out@.len() == i,
            forall|j: int| 0 <= j < i ==> *(#[trigger] out@[j]).0 == field_name(*fields, j)
                && *out@[j].1 == field_value(*fields, j),
        decreases fields.0@.len() - i,
    {
        let entry = &fields.0[i];
        out.push((&entry.0, &entry.1));
        i += 1;
    }
    out
}

}
