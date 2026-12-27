//! The specification that stands for `submit/decision/leaf.rs`. Each carrier is its bytes or its number, so each function
//! loses nothing. That the production types do the same is what the standard library and `uuid` promise.

use vstd::prelude::*;

verus! {

pub struct Text(pub Vec<u8>);
pub struct RowKey(pub Vec<u8>);
pub struct Event(pub [u8; 16]);
pub struct Raised(pub u64);

pub open spec fn text_bytes(text: Text) -> Seq<u8> { text.0@ }

pub open spec fn row_key_bytes(key: RowKey) -> Seq<u8> { key.0@ }

pub open spec fn event_bytes(id: Event) -> Seq<u8> { id.0@ }

pub open spec fn raised_value(value: Raised) -> u64 { value.0 }

pub fn text(value: &Text) -> (out: &[u8])
    ensures out@ == text_bytes(*value),
{
    value.0.as_slice()
}

pub fn row_key(key: &RowKey) -> (out: &[u8])
    ensures out@ == row_key_bytes(*key),
{
    key.0.as_slice()
}

pub fn event(id: &Event) -> (out: &[u8; 16])
    ensures out@ == event_bytes(*id),
{
    &id.0
}

pub fn raised(value: &Raised) -> (out: u64)
    ensures out == raised_value(*value),
{
    value.0
}

}
