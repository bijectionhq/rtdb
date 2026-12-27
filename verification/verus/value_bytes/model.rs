//! The declarations of `rtdb_typed_model::model` that `value_bytes.rs` and the order of values read. Their matches name every
//! variant and every field, so they compile against these declarations and the crate's only while both have the same. A float
//! is its bits here: `raw` are the bits, and `word` is the key that the total order compares.

use std::collections::BTreeMap;

use vstd::prelude::*;

verus! {

#[derive(Clone, Copy)]
pub struct F64(pub u64);

/// The float that these bits are.
pub uninterp spec fn float_of(bits: u64) -> f64;

impl F64 {
    pub open spec fn raw(self) -> u64 { self.0 }

    pub open spec fn word(self) -> u64 { crate::float_bits::key_of(self.0) }

    pub open spec fn held(self) -> f64 { float_of(self.0) }

    pub fn bits(self) -> (out: u64) ensures out == self.raw() { self.0 }

    /// The crate returns the field itself. This body never answers, so the contract assumes nothing.
    #[verifier::exec_allows_no_decreases_clause]
    pub fn get(self) -> (out: f64)
        ensures out == self.held(),
    {
        loop {}
    }

    pub fn order_key(self) -> (out: u64)
        ensures out == self.word(),
    {
        crate::float_bits::key(self.0)
    }
}

#[derive(Clone, Copy)]
pub struct F32(pub u32);

impl F32 {
    pub open spec fn raw(self) -> u32 { self.0 }

    pub fn bits(self) -> (out: u32) ensures out == self.raw() { self.0 }
}

/// The numbers of a vector, of which no contract speaks. This body never answers.
#[verifier::exec_allows_no_decreases_clause]
pub fn plain_components(components: &[F32]) -> std::borrow::Cow<'_, [f32]> { loop {} }

pub enum Value {
    Null,
    Bool(bool),
    Int64(i64),
    Float64(F64),
    Utf8(String),
    Binary(Vec<u8>),
    Timestamp(i64),
    Id(Vec<u8>),
    Vector(Vec<F32>),
    Point { lon: F64, lat: F64 },
    List(Vec<Value>),
    Struct(BTreeMap<String, Value>),
    Decimal { scale: u8, unscaled: i128 },
    Geometry(Vec<u8>),
}

impl Value {
    /// The value with one NaN, as an answer shows it. No contract speaks of it, and this body never answers.
    #[verifier::exec_allows_no_decreases_clause]
    pub(crate) fn canonical(self) -> Self { loop {} }
}

}
