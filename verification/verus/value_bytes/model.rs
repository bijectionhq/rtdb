//! The declarations of `rtdb_schema::model` that `value_bytes.rs` and the order of values read. Their matches name every
//! variant and every field, so they compile against these declarations and the crate's only while both have the same.

use std::collections::BTreeMap;

use vstd::prelude::*;

verus! {

/// The crate supplies a float and its bits together.
/// Allow every pair here so reading the float assumes no conversion law.
#[derive(Clone, Copy)]
pub struct F64(pub u64, pub f64);

impl F64 {
    pub open spec fn raw(self) -> u64 { self.0 }

    pub open spec fn word(self) -> u64 { crate::float_bits::key_of(self.0) }

    pub open spec fn held(self) -> f64 { self.1 }

    pub fn bits(self) -> (out: u64) ensures out == self.raw() { self.0 }

    pub fn get(self) -> (out: f64)
        ensures out == self.held(),
    {
        self.1
    }

    pub fn order_key(self) -> (out: u64)
        ensures out == self.word(),
    {
        crate::float_bits::key(self.0)
    }
}

#[derive(Clone, Copy)]
pub struct F32(pub u32, pub f32);

impl F32 {
    pub open spec fn raw(self) -> u32 { self.0 }

    pub fn bits(self) -> (out: u32) ensures out == self.raw() { self.0 }
}

/// Collect the stored floats in order, independently of the bits read by the byte writer.
pub fn plain_components(components: &[F32]) -> (out: std::borrow::Cow<'_, [f32]>)
    ensures out matches std::borrow::Cow::Owned(values)
        && values@.len() == components@.len()
        && (forall|i: int| 0 <= i < values@.len() ==> #[trigger] values@[i] == components@[i].1),
{
    let mut values = Vec::with_capacity(components.len());
    while values.len() < components.len()
        invariant
            values@.len() <= components@.len(),
            forall|i: int| 0 <= i < values@.len() ==> #[trigger] values@[i] == components@[i].1,
        decreases components.len() - values.len(),
    {
        let next = components[values.len()].1;
        values.push(next);
    }
    std::borrow::Cow::Owned(values)
}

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
