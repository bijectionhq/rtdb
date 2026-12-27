//! The declarations of `rtdb_typed_model::model` that these files read. Their matches name every variant, so they compile against
//! this declaration and the crate's. A float is its bits here, and `order_key` is the function that the crate calls.

use vstd::prelude::*;

verus! {
#[derive(Clone, Copy)]
pub struct F64(pub u64);

/// The float that these bits are.
pub uninterp spec fn float_of(bits: u64) -> f64;

impl F64 {
    pub open spec fn word(self) -> u64 { crate::float_bits::key_of(self.0) }

    pub open spec fn held(self) -> f64 { float_of(self.0) }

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

/// The numbers of a vector, of which no contract speaks. This body never answers.
#[verifier::exec_allows_no_decreases_clause]
pub fn plain_components(components: &[u32]) -> std::borrow::Cow<'_, [f32]> { loop {} }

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
    Vector(Vec<u32>),
    Point { lon: F64, lat: F64 },
    List(Vec<Value>),
    Struct(u64),
    Decimal { scale: u8, unscaled: i128 },
    Geometry(Vec<u8>),
}
}

pub use crate::index_value;
