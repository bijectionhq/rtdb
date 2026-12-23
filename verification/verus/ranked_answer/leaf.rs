//! The specification that stands for `maintained/ranked_answer/leaf.rs`. A string is its bytes and a float its number, so
//! each function loses nothing but which NaN a float was, as `F64` compares them.

use vstd::prelude::*;
use crate::model::F64;

verus! {

pub struct Text(pub Vec<u8>);

pub open spec fn text_bytes(text: Text) -> Seq<u8> { text.0@ }

pub open spec fn one_nan(value: F64) -> u64 { value.0 }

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

pub fn float(value: &F64) -> (out: u64)
    ensures out == one_nan(*value),
{
    value.0
}

}
