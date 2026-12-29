//! The declarations of `rtdb_schema::model` that these files read. Their matches name every variant, so they compile against
//! this declaration and the crate's.

use vstd::prelude::*;

verus! {
/// The crate supplies a float and its bits together.
/// Allow every pair here so reading the float assumes no conversion law.
#[derive(Clone, Copy)]
pub struct F64(pub u64, pub f64);

/// The float that these bits are.
pub uninterp spec fn float_of(bits: u64) -> f64;

impl F64 {
    pub open spec fn from_bits(bits: u64) -> Self { F64(bits, float_of(bits)) }

    pub open spec fn word(self) -> u64 { crate::float_bits::key_of(self.0) }

    pub open spec fn held(self) -> f64 { self.1 }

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

/// The model stores the inner floats directly, in the order the index reads them.
pub fn plain_components(components: &[f32]) -> (out: std::borrow::Cow<'_, [f32]>)
    ensures out matches std::borrow::Cow::Owned(values) && values@ == components@,
{
    std::borrow::Cow::Owned(vstd::slice::slice_to_vec(components))
}

/// The number that a struct holds stands for fields that no proof reads.
pub enum Value {
    Null,
    Bool(bool),
    Int64(i64),
    Float64(F64),
    Utf8(String),
    Binary(Vec<u8>),
    Timestamp(i64),
    Id(Vec<u8>),
    Vector(Vec<f32>),
    Point { lon: F64, lat: F64 },
    List(Vec<Value>),
    Struct(u64),
    Decimal { scale: u8, unscaled: i128 },
    Geometry(Vec<u8>),
}
}

pub use crate::index_value;
