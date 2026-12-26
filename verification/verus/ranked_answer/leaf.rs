//! The model of `maintained/ranked_answer/leaf.rs` exposes the UTF-8 bytes and all binary64 bits.

use vstd::prelude::*;
use crate::model::F64;

verus! {

pub struct Text(pub Vec<u8>);

pub open spec fn text_bytes(text: Text) -> Seq<u8> { text.0@ }

pub proof fn a_text_fits(text: Text)
    ensures text_bytes(text).len() <= u64::MAX,
{
    assert(text.0.len() == text.0@.len());
}

pub fn text(value: &Text) -> (out: &[u8])
    ensures out@ == text_bytes(*value),
{
    value.0.as_slice()
}

pub fn bits(value: &F64) -> (out: u64)
    ensures out == value.0,
{
    value.0
}

}
